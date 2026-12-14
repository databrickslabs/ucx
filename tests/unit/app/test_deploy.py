import hashlib
import subprocess
import zipfile
from pathlib import Path
from unittest.mock import create_autospec, patch

import pytest
import yaml
from databricks.labs.blueprint.installation import MockInstallation
from databricks.labs.blueprint.installer import InstallState
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.apps import App
from databricks.sdk.service.iam import AccessControlRequest, PermissionLevel
from databricks.sdk.service.workspace import ObjectInfo

from databricks.labs.ucx.__about__ import __version__
from databricks.labs.ucx.app import deploy
from databricks.labs.ucx.app.deploy import AppDeployer, AppDeploymentError, app_name, build_wheel, source_root
from databricks.labs.ucx.cli import deploy_app
from databricks.labs.ucx.config import WorkspaceConfig
from databricks.labs.ucx.contexts.workspace_cli import WorkspaceContext

BUNDLE_SOURCE = Path(deploy.__file__).parent / "bundle"
REQUIREMENTS = "fastapi==0.135.4 \\\n    --hash=sha256:abc\n"
WHEEL_NAME = "databricks_labs_ucx-0.61.0-py3-none-any.whl"


def make_wheel(target: Path, *, with_frontend: bool = True) -> Path:
    path = target / WHEEL_NAME
    with zipfile.ZipFile(path, "w") as archive:
        for name in ("databricks.yml", "app.yaml"):
            archive.write(BUNDLE_SOURCE / name, f"databricks/labs/ucx/app/bundle/{name}")
        archive.writestr("databricks/labs/ucx/app/bundle/requirements.txt", REQUIREMENTS)
        if with_frontend:
            archive.writestr("databricks/labs/ucx/app/static/index.html", "<html></html>")
    return path


@pytest.fixture
def installation() -> MockInstallation:
    return MockInstallation(
        {
            "config.yml": {"inventory_database": "ucx", "warehouse_id": "wh-1", "connect": {"host": "a", "token": "b"}},
            "state.json": {"resources": {"jobs": {"assessment": "1", "migrate-tables": "2"}}},
        }
    )


@pytest.fixture
def apps_ws() -> WorkspaceClient:
    ws = create_autospec(WorkspaceClient)
    ws.apps.get.return_value = App(
        name="ucx-app-0-61-0", url="https://ucx-123.databricksapps.com", service_principal_client_id="sp-1"
    )
    ws.workspace.get_status.return_value = ObjectInfo(object_id=987)
    ws.config.host = "https://example.cloud.databricks.com"
    ws.config.authenticate.return_value = {"Authorization": "Bearer workspace-token"}
    return ws


class StagingRecorder:
    """Records the bundle commands, and the staged files at the time of the first command."""

    def __init__(self):
        self.commands: list[list[str]] = []
        self.files: dict[str, str] = {}
        self.envs: list[dict[str, str]] = []

    def __call__(self, args: list[str], cwd: Path, env: dict[str, str]) -> None:
        self.commands.append(args)
        self.envs.append(env)
        if not self.files:
            for path in cwd.rglob("*"):
                if path.is_file():
                    rel = str(path.relative_to(cwd))
                    self.files[rel] = "<wheel>" if rel.endswith(".whl") else path.read_text()


def make_deployer(workspace, install, recorder, **kwargs) -> AppDeployer:
    config = install.load(WorkspaceConfig)
    kwargs.setdefault("build", make_wheel)
    return AppDeployer(
        workspace, install, config, InstallState.from_installation(install), run_bundle=recorder, **kwargs
    )


@pytest.mark.parametrize(
    "version, expected",
    [("0.61.0", "ucx-app-0-61-0"), ("1.2.13", "ucx-app-1-2-13"), ("0.61.1+120261116135649", "ucx-app-0-61-1")],
)
def test_app_name_from_version(version, expected) -> None:
    assert app_name(version) == expected


def test_app_name_of_this_version() -> None:
    assert app_name() == app_name(__version__)


def test_app_name_rejects_unparsable_version() -> None:
    with pytest.raises(AppDeploymentError, match="app name"):
        app_name("main")


def test_deploy_builds_stages_and_runs_bundle(apps_ws, installation) -> None:
    recorder = StagingRecorder()
    built_hashes: list[str] = []

    def build(target: Path) -> Path:
        wheel = make_wheel(target)
        built_hashes.append(hashlib.sha256(wheel.read_bytes()).hexdigest())
        return wheel

    app = make_deployer(apps_ws, installation, recorder, build=build).deploy(run_as_sp=False)

    assert app.name == app_name()
    assert app.url == "https://ucx-123.databricksapps.com"
    assert len(built_hashes) == 1
    variables = [
        f"--var=app_name={app_name()}",
        "--var=warehouse_id=wh-1",
        f"--var=bundle_root=/Workspace{installation.install_folder()}/app/{app_name()}",
    ]
    assert recorder.commands == [["bundle", "deploy", *variables], ["bundle", "run", "ucx_app", *variables]]
    assert set(recorder.files) == {"databricks.yml", "app/app.yaml", "app/requirements.txt", f"app/wheels/{WHEEL_NAME}"}
    env = {e["name"]: e["value"] for e in yaml.safe_load(recorder.files["app/app.yaml"])["env"]}
    assert env == {"UCX_APP_AUTH_MODE": "obo", "UCX_INSTALL_FOLDER": ""}
    wheel_hash = built_hashes[0]
    assert (
        recorder.files["app/requirements.txt"]
        == f"{REQUIREMENTS}./wheels/{WHEEL_NAME} \\\n    --hash=sha256:{wheel_hash}\n"
    )
    bundle = yaml.safe_load(recorder.files["databricks.yml"])
    assert bundle["resources"]["apps"]["ucx_app"]["source_code_path"] == "./app"
    apps_ws.apps.get.assert_called_once_with(app_name())


def test_deploy_grants_job_runs_to_app(apps_ws, installation) -> None:
    make_deployer(apps_ws, installation, StagingRecorder()).deploy(run_as_sp=False)

    grant = [AccessControlRequest(service_principal_name="sp-1", permission_level=PermissionLevel.CAN_MANAGE_RUN)]
    assert [c.args for c in apps_ws.permissions.update.call_args_list] == [("jobs", "1"), ("jobs", "2")]
    assert all(c.kwargs == {"access_control_list": grant} for c in apps_ws.permissions.update.call_args_list)


def test_deploy_as_service_principal(apps_ws, installation) -> None:
    recorder = StagingRecorder()

    make_deployer(apps_ws, installation, recorder).deploy(run_as_sp=True)

    env = {e["name"]: e["value"] for e in yaml.safe_load(recorder.files["app/app.yaml"])["env"]}
    assert env == {"UCX_APP_AUTH_MODE": "sp", "UCX_INSTALL_FOLDER": installation.install_folder()}
    apps_ws.permissions.update.assert_any_call(
        "directories",
        "987",
        access_control_list=[
            AccessControlRequest(service_principal_name="sp-1", permission_level=PermissionLevel.CAN_EDIT)
        ],
    )


def test_deploy_with_name_override(apps_ws, installation) -> None:
    recorder = StagingRecorder()

    make_deployer(apps_ws, installation, recorder, name="ucx-test-abc").deploy(run_as_sp=False)

    assert "--var=app_name=ucx-test-abc" in recorder.commands[0]
    apps_ws.apps.get.assert_called_once_with("ucx-test-abc")


def test_deploy_rejects_wheel_without_frontend(apps_ws, installation) -> None:
    recorder = StagingRecorder()
    deployer = make_deployer(apps_ws, installation, recorder, build=lambda t: make_wheel(t, with_frontend=False))

    with pytest.raises(AppDeploymentError, match="doesn't contain the app"):
        deployer.deploy(run_as_sp=False)
    assert not recorder.commands


def test_source_root_is_this_checkout() -> None:
    root = source_root()

    assert (root / "pyproject.toml").is_file()
    assert (root / "src" / "databricks" / "labs" / "ucx" / "app" / "deploy.py").is_file()


def test_build_wheel_with_pip(tmp_path) -> None:
    def pip_wheel(args, **_):
        (tmp_path / WHEEL_NAME).write_bytes(b"wheel")
        return subprocess.CompletedProcess(args, returncode=0, stdout="", stderr="")

    with patch.object(deploy.subprocess, "run", side_effect=pip_wheel) as run:
        wheel = build_wheel(tmp_path)

    assert wheel == tmp_path / WHEEL_NAME
    args = run.call_args.args[0]
    assert args[1:4] == ["-m", "pip", "wheel"]
    assert "--no-deps" in args
    assert args[-1] == str(source_root())


def test_build_wheel_failure(tmp_path) -> None:
    failed = subprocess.CompletedProcess([], returncode=1, stdout="", stderr="no hatchling")

    with (
        patch.object(deploy.subprocess, "run", return_value=failed),
        pytest.raises(AppDeploymentError, match="hatchling"),
    ):
        build_wheel(tmp_path)


def test_committed_requirements_pin_the_app_dependencies() -> None:
    requirements = (BUNDLE_SOURCE / "requirements.txt").read_text()

    for package in ("fastapi==", "uvicorn==", "gunicorn==", "databricks-sdk=="):
        assert package in requirements
    assert "--hash=sha256:" in requirements


def test_committed_frontend_exists() -> None:
    assert (Path(deploy.__file__).parent / "static" / "index.html").is_file()


def test_cli_deploy_app(apps_ws, installation, tmp_path) -> None:
    ctx = WorkspaceContext(apps_ws).replace(installation=installation)

    def pip_and_cli(args, **_):
        if "pip" in args:
            make_wheel(Path(args[args.index("--wheel-dir") + 1]))
        return subprocess.CompletedProcess(args, returncode=0, stdout="", stderr="")

    with (
        patch.object(deploy.shutil, "which", return_value="/usr/local/bin/databricks"),
        patch.object(deploy.subprocess, "run", side_effect=pip_and_cli) as run,
        patch("webbrowser.open") as open_browser,
    ):
        deploy_app(apps_ws, run_as_sp=False, ctx=ctx)

    commands = [c.args[0] for c in run.call_args_list]
    assert commands[0][1:4] == ["-m", "pip", "wheel"]
    assert [c[:3] for c in commands[1:]] == [
        ["/usr/local/bin/databricks", "bundle", "deploy"],
        ["/usr/local/bin/databricks", "bundle", "run"],
    ]
    open_browser.assert_called_once_with("https://ucx-123.databricksapps.com")


def test_bundle_command_failure(tmp_path) -> None:
    failed = subprocess.CompletedProcess([], returncode=1, stdout="", stderr="Error: app name already in use")
    with (
        patch.object(deploy.shutil, "which", return_value="/usr/local/bin/databricks"),
        patch.object(deploy.subprocess, "run", return_value=failed),
        pytest.raises(AppDeploymentError, match="app name already in use"),
    ):
        deploy.run_bundle_command(["bundle", "deploy"], tmp_path, {})


def test_bundle_command_requires_cli(tmp_path) -> None:
    with patch.object(deploy.shutil, "which", return_value=None), pytest.raises(AppDeploymentError, match="CLI"):
        deploy.run_bundle_command(["bundle", "deploy"], tmp_path, {})


def test_bundle_commands_use_the_workspace_client_credentials(apps_ws, installation) -> None:
    recorder = StagingRecorder()
    inherited = {
        "DATABRICKS_HOST": "https://example.cloud.databricks.com",
        "DATABRICKS_AUTH_TYPE": "databricks-cli",
        "DATABRICKS_CONFIG_PROFILE": "stale",
        "DATABRICKS_CLIENT_SECRET": "inherited-secret",
        "ARM_CLIENT_SECRET": "azure-secret",
        "PATH": "/usr/bin",
    }

    deployer = make_deployer(apps_ws, installation, recorder)

    with patch.dict("os.environ", inherited, clear=True):
        deployer.deploy(run_as_sp=False)

    assert (
        recorder.envs[0]
        == recorder.envs[1]
        == {
            "PATH": "/usr/bin",
            "DATABRICKS_HOST": "https://example.cloud.databricks.com",
            "DATABRICKS_TOKEN": "workspace-token",
            "DATABRICKS_AUTH_TYPE": "pat",
        }
    )


def test_cli_environment_requires_bearer_token(apps_ws) -> None:
    apps_ws.config.authenticate.return_value = {}

    with pytest.raises(AppDeploymentError, match="bearer token"):
        deploy.cli_environment(apps_ws)


def test_bundle_root_keeps_workspace_prefix(apps_ws) -> None:
    install = MockInstallation(
        {"config.yml": {"inventory_database": "ucx", "warehouse_id": "w", "connect": {"host": "a", "token": "b"}}},
        is_global=True,
    )
    recorder = StagingRecorder()

    with patch.object(MockInstallation, "install_folder", return_value="/Workspace/Applications/ucx"):
        make_deployer(apps_ws, install, recorder).deploy(run_as_sp=False)

    assert "--var=bundle_root=/Workspace/Applications/ucx/app/" + app_name() in recorder.commands[0]
