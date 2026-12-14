"""Deployment of the UCX Databricks App: `databricks labs ucx deploy-app`.

The app runs a UCX wheel that is built on the fly from the installed UCX source, the same way the UCX installer builds
the wheel for its workflows. The frontend and the hashed requirements (generated from uv.lock) are committed in the
package, so building the wheel only needs Python.
"""

import hashlib
import logging
import os
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from string import Template

from databricks.labs.blueprint.installation import Installation
from databricks.labs.blueprint.installer import InstallState
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.iam import AccessControlRequest, PermissionLevel

from databricks.labs.ucx.__about__ import __version__
from databricks.labs.ucx.app.auth import AuthMode
from databricks.labs.ucx.config import WorkspaceConfig

logger = logging.getLogger(__name__)

BUNDLE_PREFIX = "databricks/labs/ucx/app/bundle/"
FRONTEND_INDEX = "databricks/labs/ucx/app/static/index.html"
APP_RESOURCE_KEY = "ucx_app"

BundleRunner = Callable[[list[str], Path, dict[str, str]], None]
WheelBuilder = Callable[[Path], Path]


class AppDeploymentError(RuntimeError):
    """The app could not be deployed."""


def app_name(version: str = __version__) -> str:
    """The app is named after the UCX version: ucx-app-0-61-0. App names allow lowercase letters, digits and hyphens."""
    match = re.match(r"(\d+)\.(\d+)\.(\d+)", version)
    if not match:
        raise AppDeploymentError(f"Can't derive the app name from UCX version {version}")
    return "ucx-app-" + "-".join(match.groups())


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def source_root() -> Path:
    """The root of the UCX source that is running: a git checkout, or the source that `databricks labs install` unpacked."""
    for candidate in Path(__file__).resolve().parents:
        if (candidate / "pyproject.toml").is_file() and (candidate / "src" / "databricks" / "labs" / "ucx").is_dir():
            return candidate
    raise AppDeploymentError("UCX source not found: deploy-app builds the app from the installed UCX source")


def build_wheel(target_dir: Path) -> Path:
    """Build the UCX wheel from source, with pip like the UCX installer does."""
    root = source_root()
    logger.info(f"Building the UCX wheel from {root}")
    args = [sys.executable, "-m", "pip", "wheel", "--no-deps", "--quiet", "--wheel-dir", str(target_dir), str(root)]
    result = subprocess.run(args, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise AppDeploymentError(f"Building the UCX wheel failed:\n{result.stderr or result.stdout}")
    wheels = sorted(target_dir.glob("databricks_labs_ucx-*.whl"))
    if not wheels:
        raise AppDeploymentError(f"Building the UCX wheel produced no wheel in {target_dir}")
    return wheels[-1]


def cli_environment(ws: WorkspaceClient) -> dict[str, str]:
    """Environment for a Databricks CLI subprocess, authenticated like the given workspace client.

    The labs CLI passes the host and an auth type to UCX, but not the profile. A CLI subprocess that inherits them looks
    up its token cache by host, which fails when the login was stored for the profile. So the subprocess gets the host
    and a token of the workspace client that UCX is using, and no other Databricks authentication settings.
    """
    authorization = ws.config.authenticate().get("Authorization", "")
    if not authorization.startswith("Bearer "):
        raise AppDeploymentError("Can't pass the workspace authentication to the Databricks CLI: no bearer token")
    env = {k: v for k, v in os.environ.items() if not k.startswith(("DATABRICKS_", "ARM_", "AZURE_", "GOOGLE_"))}
    env["DATABRICKS_HOST"] = str(ws.config.host)
    env["DATABRICKS_TOKEN"] = authorization.removeprefix("Bearer ")
    env["DATABRICKS_AUTH_TYPE"] = "pat"
    return env


def run_bundle_command(args: list[str], cwd: Path, env: dict[str, str]) -> None:
    """Run a Databricks CLI command, authenticated through the given environment, see :func:`cli_environment`."""
    cli = shutil.which("databricks")
    if not cli:
        raise AppDeploymentError("Databricks CLI not found on PATH: it's needed to deploy the app bundle")
    logger.info(f"Running: databricks {' '.join(args)}")
    result = subprocess.run([cli, *args], cwd=cwd, env=env, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise AppDeploymentError(f"databricks {' '.join(args[:2])} failed:\n{result.stderr or result.stdout}")


@dataclass
class DeployedApp:
    name: str
    url: str
    service_principal: str


class AppDeployer:
    def __init__(
        self,
        ws: WorkspaceClient,
        installation: Installation,
        config: WorkspaceConfig,
        install_state: InstallState,
        *,
        run_bundle: BundleRunner = run_bundle_command,
        build: WheelBuilder = build_wheel,
        name: str | None = None,
    ):
        self._ws = ws
        self._installation = installation
        self._config = config
        self._install_state = install_state
        self._run_bundle = run_bundle
        self._build = build
        self._name = name or app_name()

    def deploy(self, *, run_as_sp: bool) -> DeployedApp:
        auth_mode = AuthMode.SP if run_as_sp else AuthMode.OBO
        with tempfile.TemporaryDirectory(prefix="ucx-app-") as tmp:
            staging = Path(tmp) / "bundle"
            wheel = self._build(Path(tmp))
            self._stage(staging, wheel, auth_mode)
            variables = [
                f"--var=app_name={self._name}",
                f"--var=warehouse_id={self._config.warehouse_id}",
                f"--var=bundle_root={self._bundle_root()}",
            ]
            env = cli_environment(self._ws)
            self._run_bundle(["bundle", "deploy", *variables], staging, env)
            self._run_bundle(["bundle", "run", APP_RESOURCE_KEY, *variables], staging, env)
        app = self._ws.apps.get(self._name)
        service_principal = app.service_principal_client_id
        if not service_principal:
            raise AppDeploymentError(f"App {self._name} has no service principal")
        self._grant_job_runs(service_principal)
        if auth_mode == AuthMode.SP:
            self._grant_install_folder(service_principal)
            logger.warning(
                f"The app runs as service principal {service_principal}: grant it read access to the inventory "
                f"schema hive_metastore.{self._config.inventory_database}, and to the tables it migrates."
            )
        return DeployedApp(name=self._name, url=app.url or "", service_principal=service_principal)

    def _bundle_root(self) -> str:
        """The bundle folder, as a full workspace path: the Apps API rejects a source code path without /Workspace."""
        folder = f"{self._installation.install_folder()}/app/{self._name}"
        return folder if folder.startswith("/Workspace/") else f"/Workspace{folder}"

    def _stage(self, staging: Path, wheel: Path, auth_mode: AuthMode) -> None:
        """Lay out the bundle: databricks.yml, and app/ with app.yaml, requirements.txt and the wheel.

        The bundle files come from the wheel, so the templates always match the code that runs.
        """
        with zipfile.ZipFile(wheel) as archive:
            names = set(archive.namelist())
            missing = {FRONTEND_INDEX, f"{BUNDLE_PREFIX}requirements.txt"} - names
            if missing:
                raise AppDeploymentError(f"{wheel.name} doesn't contain the app ({', '.join(sorted(missing))})")

            def read(name: str) -> str:
                return archive.read(f"{BUNDLE_PREFIX}{name}").decode("utf-8")

            app_dir = staging / "app"
            (app_dir / "wheels").mkdir(parents=True)
            (staging / "databricks.yml").write_text(read("databricks.yml"))
            install_folder = self._installation.install_folder() if auth_mode == AuthMode.SP else ""
            app_yaml = Template(read("app.yaml")).substitute(auth_mode=auth_mode.value, install_folder=install_folder)
            (app_dir / "app.yaml").write_text(app_yaml)
            shutil.copy(wheel, app_dir / "wheels" / wheel.name)
            # Every requirement has a hash, so pip runs in hash-checking mode: the wheel needs one too.
            requirements = read("requirements.txt").rstrip("\n")
            requirements += f"\n./wheels/{wheel.name} \\\n    --hash=sha256:{sha256(wheel)}\n"
            (app_dir / "requirements.txt").write_text(requirements)

    def _grant_job_runs(self, service_principal: str) -> None:
        # User authorization has no Jobs API scope: the app always starts and watches workflows as its SP.
        for workflow, job_id in self._install_state.jobs.items():
            logger.info(f"Granting CAN_MANAGE_RUN on {workflow} to the app")
            self._ws.permissions.update(
                "jobs",
                str(job_id),
                access_control_list=[
                    AccessControlRequest(
                        service_principal_name=service_principal, permission_level=PermissionLevel.CAN_MANAGE_RUN
                    )
                ],
            )

    def _grant_install_folder(self, service_principal: str) -> None:
        install_folder = self._installation.install_folder()
        status = self._ws.workspace.get_status(install_folder)
        logger.info(f"Granting CAN_EDIT on {install_folder} to the app")
        self._ws.permissions.update(
            "directories",
            str(status.object_id),
            access_control_list=[
                AccessControlRequest(
                    service_principal_name=service_principal, permission_level=PermissionLevel.CAN_EDIT
                )
            ],
        )
