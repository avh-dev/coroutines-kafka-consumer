#!/usr/bin/env python3

from __future__ import annotations

import argparse
import fcntl
import getpass
import hashlib
import ipaddress
import json
import os
import re
import shlex
import socket
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence

try:
    import yaml
except ModuleNotFoundError as error:
    if error.name != "yaml":
        raise
    yaml = None


SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[3]
sys.path.insert(0, str(SCRIPT_DIR.parent / "assets/helpers"))

from checkout_git import clean_head
from hardware_snapshot import SNAPSHOT_PATH, collect_hardware_snapshot
from registry_images import bindings, manifest_digest, registry_address

DEFAULT_CONFIG = REPO_ROOT / ".demo-infra/internal-lab/lab.yaml"
INSTALLED_EXPERIMENT_SERVICE = Path("state/experiment/experiment-service.py")
PENDING_WORKER_CONFIG = "worker-setup.yaml"
BOOTSTRAP_SCRIPT = SCRIPT_DIR / "bootstrap-host.sh"
UPDATE_SCRIPT = SCRIPT_DIR / "update-lab.sh"
USER_PATTERN = re.compile(r"^[a-z_][a-z0-9_-]*[$]?$")
ADDRESS_PATTERN = re.compile(r"^[A-Za-z0-9._:-]+$")
PATH_PATTERN = re.compile(r"^/[A-Za-z0-9._/-]+$")
ENV_OVERRIDE_PATTERN = re.compile(r"^[A-Z_][A-Z0-9_]*=.*$")


@dataclass(frozen=True)
class Node:
    name: str
    host: str
    admin_user: str
    lab_address: str
    k3s_name: str
    roles: tuple[str, ...]

    @property
    def local(self) -> bool:
        return self.host == "local"

    @property
    def ssh_host(self) -> str:
        return "127.0.0.1" if self.local else self.host


@dataclass(frozen=True)
class LabConfig:
    path: Path
    topology: str
    runtime_user: str
    lab_root: Path
    public_key: Path | None
    telegram_env: Path
    performance_cpu_khz: int
    application_link: str
    redis_address: str
    nodes: tuple[Node, ...]
    checkout: bool = False
    worker_cpu_khz: int | None = None

    @property
    def infra(self) -> Node:
        return next(node for node in self.nodes if "controller" in node.roles)

    @property
    def application(self) -> Node:
        return next(node for node in self.nodes if "application" in node.roles)

    @property
    def split(self) -> bool:
        return self.topology == "split-application"


def _mapping(value: Any, context: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(f"{context} must be an object")
    return value


def _non_empty(value: Any, context: str) -> str:
    text = str(value or "").strip()
    if not text:
        raise ValueError(f"{context} is required")
    return text


def default_performance_cpu_khz(topology: str) -> int:
    return 2_000_000 if topology == "split-application" else 0


def load_config(path: Path) -> LabConfig:
    if not path.is_file():
        raise FileNotFoundError(f"Lab configuration was not found: {path}. Run 'lab.sh init' first.")
    document = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    root = _mapping(document, "lab configuration")
    if root.get("version") not in {1, 2}:
        raise ValueError("lab configuration version must be 1 or 2")
    checkout = root["version"] == 2
    topology = _non_empty(root.get("topology"), "topology")
    if topology not in {"single-host", "split-application"}:
        raise ValueError(f"topology must be single-host or split-application; got {topology!r}")
    runtime = _mapping(root.get("runtime"), "runtime")
    runtime_user = getpass.getuser() if checkout else _non_empty(runtime.get("user"), "runtime.user")
    if not USER_PATTERN.fullmatch(runtime_user):
        raise ValueError(f"runtime.user is not a valid Linux user: {runtime_user!r}")
    lab_root = path.resolve().parent if checkout else Path(_non_empty(runtime.get("root"), "runtime.root"))
    if not lab_root.is_absolute() or lab_root == Path("/") or not PATH_PATTERN.fullmatch(str(lab_root)):
        raise ValueError("runtime.root must be a non-root absolute path")
    operator = _mapping(root.get("operator"), "operator")
    public_key = None if checkout else Path(_non_empty(operator.get("public_key"), "operator.public_key")).expanduser()
    telegram_env = Path(str(operator.get("telegram_env") or "~/.config/ckc-lab/telegram.env")).expanduser()
    performance_cpu_khz = int(runtime.get("performance_cpu_khz", default_performance_cpu_khz(topology)))
    if performance_cpu_khz < 0:
        raise ValueError("runtime.performance_cpu_khz must be zero or a positive integer")
    worker_cpu_khz = int(runtime.get("worker_cpu_khz", 2_000_000)) if checkout and topology == "split-application" else None
    if worker_cpu_khz is not None and worker_cpu_khz < 0:
        raise ValueError("runtime.worker_cpu_khz must be zero or a positive integer")
    network = root.get("network") or {}
    network = _mapping(network, "network")
    application_link = str(network.get("application_link") or ("lan" if topology == "split-application" else "local"))
    if application_link not in {"local", "direct", "lan"}:
        raise ValueError("network.application_link must be local, direct, or lan")
    if topology == "single-host" and application_link != "local":
        raise ValueError("single-host topology requires network.application_link=local")
    if topology == "split-application" and application_link == "local":
        raise ValueError("split-application topology requires network.application_link=direct or lan")
    nodes_value = _mapping(root.get("nodes"), "nodes")
    nodes: list[Node] = []
    for name, raw_node in nodes_value.items():
        node = _mapping(raw_node, f"nodes.{name}")
        host = _non_empty(node.get("host"), f"nodes.{name}.host")
        admin_user = _non_empty(node.get("admin_user"), f"nodes.{name}.admin_user")
        if not USER_PATTERN.fullmatch(admin_user):
            raise ValueError(f"nodes.{name}.admin_user is not a valid Linux user: {admin_user!r}")
        lab_address = _non_empty(node.get("lab_address"), f"nodes.{name}.lab_address")
        if not ADDRESS_PATTERN.fullmatch(host) or not ADDRESS_PATTERN.fullmatch(lab_address):
            raise ValueError(f"nodes.{name} host and lab_address must be host names or IP addresses")
        roles_value = node.get("roles")
        if not isinstance(roles_value, list) or not roles_value:
            raise ValueError(f"nodes.{name}.roles must be a non-empty list")
        default_k3s_name = socket.gethostname() if host == "local" else host
        k3s_name = _non_empty(node.get("k3s_name") or default_k3s_name, f"nodes.{name}.k3s_name")
        if not re.fullmatch(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?", k3s_name):
            raise ValueError(f"nodes.{name}.k3s_name is not a valid Kubernetes node name: {k3s_name!r}")
        nodes.append(Node(str(name), host, admin_user, lab_address, k3s_name, tuple(str(role) for role in roles_value)))
    controllers = [node for node in nodes if "controller" in node.roles]
    applications = [node for node in nodes if "application" in node.roles]
    if len(controllers) != 1 or len(applications) != 1:
        raise ValueError("lab topology requires exactly one controller and one application role")
    if (
        len({node.name for node in nodes}) != len(nodes)
        or len({node.lab_address for node in nodes}) != len(nodes)
        or len({node.k3s_name for node in nodes}) != len(nodes)
    ):
        raise ValueError("lab nodes must have unique names, k3s_name values, and lab_address values")
    controller = controllers[0]
    application = applications[0]
    if checkout and not controller.local:
        raise ValueError("a checkout lab must run on the local controller")
    if checkout and topology == "split-application":
        if application.local:
            raise ValueError("a checkout worker must have an SSH host")
        ipaddress.IPv4Address(application.lab_address)
    redis_address = controller.lab_address
    if "redis_address" in network:
        value = _non_empty(network["redis_address"], "network.redis_address")
        try:
            redis_address = str(ipaddress.IPv4Address(value))
        except ValueError as error:
            raise ValueError("network.redis_address must be an IPv4 address") from error
    if topology == "single-host":
        if len(nodes) != 1 or controller != application:
            raise ValueError("single-host topology requires one node with controller and application roles")
        missing = {"controller", "k3s-server", "services", "application"} - set(controller.roles)
        if missing:
            raise ValueError(f"single-host controller is missing roles: {sorted(missing)}")
    else:
        if len(nodes) != 2 or controller == application:
            raise ValueError("split-application topology requires separate controller and application nodes")
        controller_missing = {"controller", "k3s-server", "services"} - set(controller.roles)
        application_missing = {"application", "k3s-agent"} - set(application.roles)
        if controller_missing or application_missing:
            raise ValueError(
                "split-application roles are incomplete: "
                f"controller missing {sorted(controller_missing)}, application missing {sorted(application_missing)}"
            )
        if {"application", "k3s-agent"} & set(controller.roles):
            raise ValueError("split-application controller cannot have application or k3s-agent roles")
        if {"controller", "k3s-server", "services"} & set(application.roles):
            raise ValueError("split-application worker may only host the application k3s agent")
    return LabConfig(
        path, topology, runtime_user, lab_root, public_key, telegram_env,
        performance_cpu_khz, application_link, redis_address, tuple(nodes), checkout, worker_cpu_khz,
    )


def default_public_key() -> Path:
    ssh_dir = Path.home() / ".ssh"
    for name in ("id_ed25519.pub", "id_ecdsa.pub", "id_rsa.pub"):
        candidate = ssh_dir / name
        if candidate.is_file():
            return candidate
    return ssh_dir / "id_ed25519.pub"


def default_lab_address(host: str) -> str:
    if host == "local":
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
                probe.connect(("192.0.2.1", 9))
                return str(probe.getsockname()[0])
        except OSError:
            pass
    lookup = socket.gethostname() if host == "local" else host
    try:
        addresses = socket.getaddrinfo(lookup, None, socket.AF_INET, socket.SOCK_STREAM)
    except socket.gaierror:
        return ""
    values = [entry[4][0] for entry in addresses if not ipaddress.IPv4Address(entry[4][0]).is_loopback]
    return values[0] if values else ""


def prompt(label: str, default: str) -> str:
    suffix = f" [{default}]" if default else ""
    value = input(f"{label}{suffix}: ").strip()
    return value or default


def init_command(args: argparse.Namespace) -> int:
    path = args.config.resolve()
    if path.exists() and not args.force:
        raise FileExistsError(f"Lab configuration already exists: {path}. Use --force to replace it.")
    if getattr(args, "checkout", False):
        return init_checkout(args, path)
    interactive = not args.non_interactive
    host = args.host
    admin_user = args.admin_user
    lab_address = args.lab_address
    runtime_user = args.runtime_user
    lab_root = args.lab_root
    public_key = args.public_key
    telegram_env = args.telegram_env
    performance_cpu_khz = args.performance_cpu_khz
    topology = args.topology
    application_host = args.application_host
    application_admin_user = args.application_admin_user
    application_lab_address = args.application_lab_address
    application_k3s_name = args.application_k3s_name
    application_link = args.application_link
    if interactive:
        print("Internal lab setup\n")
        topology_choice = prompt("Topology (single-host/split-application)", topology)
        topology = topology_choice
        location = prompt("Run the lab on this machine? (yes/no)", "yes").lower()
        host = "local" if location in {"y", "yes"} else prompt("Lab SSH host", socket.gethostname())
        admin_user = prompt("Administrative SSH user", getpass.getuser())
        lab_address = prompt("Address used by lab services", default_lab_address(host))
        if topology == "split-application":
            application_host = prompt("Application worker SSH host", application_host or "optilab2")
            application_admin_user = prompt("Application worker administrative SSH user", application_admin_user or admin_user)
            application_lab_address = prompt(
                "Application worker address reachable from the controller",
                application_lab_address or default_lab_address(application_host),
            )
            application_k3s_name = prompt("Application worker Kubernetes node name", application_k3s_name or application_host)
            application_link = prompt("Application worker connection (direct/lan)", application_link)
        runtime_user = prompt("Lab runtime user", runtime_user)
        lab_root = prompt("Installed lab root", lab_root)
        public_key = prompt("Operator SSH public key", public_key)
        telegram_env = prompt("Optional Telegram environment file", telegram_env)
        frequency = default_performance_cpu_khz(topology) if performance_cpu_khz is None else performance_cpu_khz
        performance_cpu_khz = int(prompt("Lab CPU frequency in kHz (0 keeps the system policy)", str(frequency)))
    if performance_cpu_khz is None:
        performance_cpu_khz = default_performance_cpu_khz(topology)
    if not lab_address:
        lab_address = default_lab_address(host)
    controller_roles = ["controller", "k3s-server", "services"]
    if topology == "single-host":
        controller_roles.append("application")
    nodes: dict[str, Any] = {
        "infra": {
            "host": host,
            "admin_user": admin_user,
            "lab_address": lab_address,
            "roles": controller_roles,
        }
    }
    if topology == "split-application":
        if not application_lab_address:
            application_lab_address = default_lab_address(application_host)
        nodes["application"] = {
            "host": application_host,
            "admin_user": application_admin_user,
            "lab_address": application_lab_address,
            "k3s_name": application_k3s_name or application_host,
            "roles": ["k3s-agent", "application"],
        }
    document = {
        "version": 1,
        "topology": topology,
        "operator": {
            "public_key": str(Path(public_key).expanduser()),
            "telegram_env": str(Path(telegram_env).expanduser()),
        },
        "runtime": {
            "user": runtime_user,
            "root": lab_root,
            "performance_cpu_khz": performance_cpu_khz,
        },
        "network": {
            "application_link": "local" if topology == "single-host" else application_link,
        },
        "nodes": nodes,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    config = load_config(path)
    print(f"Lab configuration written: {path}")
    print_plan(config)
    return 0


def init_checkout(args: argparse.Namespace, path: Path) -> int:
    address = args.lab_address or default_lab_address("local")
    if not args.non_interactive:
        print("Internal lab setup\n")
        address = prompt("IPv4 address used by lab services", address)
        worker = prompt("Use a separate worker? (yes/no)", "no").lower()
        if worker in {"y", "yes"}:
            args.add_worker = True
        elif worker not in {"n", "no"}:
            raise ValueError("worker choice must be yes or no")
    try:
        ip = ipaddress.IPv4Address(address)
        if ip.is_loopback or ip.is_unspecified:
            raise ValueError(f"{ip} is not reachable from the cluster")
        address = str(ip)
    except ValueError as error:
        raise ValueError("A local IPv4 address is required for lab services") from error
    frequency = args.performance_cpu_khz or 0
    if frequency < 0:
        raise ValueError("CPU frequency must be zero or a positive integer in kHz")
    document = {
        "version": 2,
        "topology": "single-host",
        "operator": {"telegram_env": args.telegram_env},
        "runtime": {"performance_cpu_khz": frequency},
        "nodes": {"infra": {
            "host": "local",
            "admin_user": getpass.getuser(),
            "lab_address": address,
            "roles": ["controller", "k3s-server", "services", "application"],
        }},
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    print(f"Lab configuration written: {path}")
    return 0


def print_plan(config: LabConfig) -> None:
    print("\nResolved lab plan:")
    print(f"  topology:     {config.topology}")
    for node in config.nodes:
        print(f"  node:         {node.name} ({node.host}, {node.lab_address}, k3s={node.k3s_name})")
        print(f"  roles:        {', '.join(node.roles)}")
    print(f"  runtime user: {config.runtime_user}")
    print(f"  lab root:     {config.lab_root}")
    frequency = "system policy" if config.performance_cpu_khz == 0 else f"{config.performance_cpu_khz} kHz"
    print(f"  controller CPU during measurements: {frequency}")
    if config.split:
        worker_frequency = config.worker_cpu_khz if config.checkout else config.performance_cpu_khz
        print(f"  worker CPU at boot: {f'{worker_frequency} kHz' if worker_frequency else 'system policy'}")
        print(f"  application link: {config.application_link}")


def run(command: Sequence[str], *, dry_run: bool = False) -> None:
    print("+ " + shlex.join(str(value) for value in command))
    if not dry_run:
        subprocess.run([str(value) for value in command], check=True)


def capture(command: Sequence[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [str(value) for value in command],
        check=check,
        text=True,
        capture_output=True,
    )


def bootstrap_arguments(
    config: LabConfig,
    node: Node,
    public_key: Path | None,
    *,
    node_role: str,
    token_file: Path | None = None,
    k3s_version: str | None = None,
) -> list[str]:
    arguments = [
        "--node-role", node_role,
        "--node-name", node.k3s_name,
        "--server-address", config.infra.lab_address,
    ]
    if config.split and (not config.checkout or config.application_link == "direct"):
        peer = config.application if node.name == config.infra.name else config.infra
        arguments.extend(["--network-peer-address", peer.lab_address])
    if config.split and node_role == "server":
        arguments.extend(["--chrony-client-address", config.application.lab_address])
    if token_file is not None:
        arguments.extend(["--k3s-token-file", str(token_file)])
    if k3s_version is not None:
        arguments.extend(["--k3s-version", k3s_version])
    checkout_worker = config.checkout and node_role == "agent"
    arguments.extend([
        "--runtime-user", node.admin_user if checkout_worker else config.runtime_user,
        "--lab-root", str(config.lab_root),
        "--node-ip", node.lab_address,
        "--performance-cpu-khz", str(config.worker_cpu_khz if checkout_worker else config.performance_cpu_khz),
    ])
    if public_key is not None:
        arguments.extend(["--authorized-key-file", str(public_key)])
    if checkout_worker:
        arguments.append("--checkout-worker")
    elif config.checkout:
        arguments.append("--checkout-controller")
    return arguments


def bootstrap_node(
    config: LabConfig,
    node: Node,
    public_key: Path | None,
    *,
    node_role: str,
    token_file: Path | None,
    dry_run: bool,
    k3s_version: str | None = None,
) -> None:
    arguments = bootstrap_arguments(
        config, node, public_key, node_role=node_role, token_file=token_file, k3s_version=k3s_version,
    )
    if node.local:
        run(["sudo", str(BOOTSTRAP_SCRIPT), *arguments], dry_run=dry_run)
        return
    target = f"{node.admin_user}@{node.ssh_host}"
    remote_dir = "/tmp/ckc-lab-bootstrap-dry-run"
    if not dry_run:
        remote_dir = capture(["ssh", "-o", "ConnectTimeout=5", target, "mktemp -d /tmp/ckc-lab-bootstrap.XXXXXXXX"]).stdout.strip()
        if not re.fullmatch(r"/tmp/ckc-lab-bootstrap\.[A-Za-z0-9]+", remote_dir):
            raise ValueError("Worker returned an invalid bootstrap directory")
    remote_script = f"{remote_dir}/bootstrap-host.sh"
    remote_key = f"{remote_dir}/operator.pub"
    remote_token = Path(f"{remote_dir}/k3s-token") if token_file is not None else None
    try:
        run(["scp", str(BOOTSTRAP_SCRIPT), f"{target}:{remote_script}"], dry_run=dry_run)
        if config.checkout:
            run(["scp", str(SCRIPT_DIR / "configure-registry.py"), f"{target}:{remote_dir}/"], dry_run=dry_run)
        if public_key is not None:
            run(["scp", str(public_key), f"{target}:{remote_key}"], dry_run=dry_run)
        if token_file is not None:
            run(["scp", str(token_file), f"{target}:{remote_token}"], dry_run=dry_run)
        remote_arguments = bootstrap_arguments(
            config, node, Path(remote_key) if public_key else None, node_role=node_role, token_file=remote_token,
            k3s_version=k3s_version,
        )
        command = ["bash", remote_script, *remote_arguments]
        ssh_command = ["ssh", target]
        if node.admin_user != "root":
            command.insert(0, "sudo")
            ssh_command.insert(1, "-t")
        run([*ssh_command, shlex.join(command)], dry_run=dry_run)
    finally:
        if not dry_run:
            cleanup = capture(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", target,
                               f"rm -r -- {shlex.quote(remote_dir)}"], check=False)
            if cleanup.returncode:
                print(f"Could not remove the private bootstrap directory {remote_dir} on {node.host}.", file=sys.stderr)


def fetch_controller_bootstrap_material(config: LabConfig, directory: Path, *, dry_run: bool) -> tuple[Path, Path]:
    token = directory / "k3s-token"
    controller_key = directory / "controller-runtime.pub"
    controller = runtime_target(config)
    sources = (
        (config.lab_root / "config/k3s-join-token", token),
        (Path(f"/var/lib/{config.runtime_user}/.ssh/id_ed25519.pub"), controller_key),
    )
    for remote_path, local_path in sources:
        command = ["scp", f"{controller}:{remote_path}", str(local_path)]
        run(command, dry_run=dry_run)
        if dry_run:
            local_path.write_text("dry-run\n", encoding="utf-8")
            os.chmod(local_path, 0o600)
    return token, controller_key


def combined_authorized_keys(operator_key: Path, controller_key: Path, directory: Path) -> Path:
    path = directory / "worker-authorized-keys"
    values = [operator_key.read_text(encoding="utf-8").strip(), controller_key.read_text(encoding="utf-8").strip()]
    path.write_text("\n".join(value for value in values if value) + "\n", encoding="utf-8")
    os.chmod(path, 0o600)
    return path


def bootstrap_command(args: argparse.Namespace) -> int:
    config = load_config(args.config.resolve())
    public_key = config.public_key
    if public_key is not None:
        public_key = public_key.resolve()
        if not public_key.is_file():
            raise FileNotFoundError(f"Operator public key was not found: {public_key}")
    print_plan(config)
    bootstrap_node(config, config.infra, public_key, node_role="server", token_file=None, dry_run=args.dry_run)
    if config.split and not config.checkout:
        assert public_key is not None
        with tempfile.TemporaryDirectory(prefix="ckc-lab-bootstrap-") as temporary:
            directory = Path(temporary)
            token, controller_key = fetch_controller_bootstrap_material(config, directory, dry_run=args.dry_run)
            worker_keys = combined_authorized_keys(public_key, controller_key, directory)
            bootstrap_node(
                config, config.application, worker_keys,
                node_role="agent", token_file=token, dry_run=args.dry_run,
            )
    return 0


def lab_environment(config: LabConfig) -> dict[str, str]:
    node = config.infra
    worker = config.application
    values = {
        "LAB_HOST": node.lab_address,
        "LAB_SSH_HOST": node.ssh_host,
        "LAB_USER": config.runtime_user,
        "LAB_NODE_IP": node.lab_address,
        "LAB_REDIS_ADDRESS": config.redis_address,
        "LAB_ROOT": str(config.lab_root),
        "LAB_TOPOLOGY": config.topology,
        "LAB_APPLICATION_LINK": config.application_link,
        "LAB_APPLICATION_HOST": config.application.lab_address,
        "LAB_APPLICATION_SSH_HOST": config.application.ssh_host,
        "LAB_APPLICATION_TARGET": "" if not config.split else (
            f"{worker.admin_user}@{worker.ssh_host}" if config.checkout else f"{config.runtime_user}@{worker.lab_address}"
        ),
        "LAB_APPLICATION_NODE_SELECTOR": "" if not config.split else "ckc.dev/role=application",
        "LAB_CONTROLLER_NODE_SELECTOR": "" if not config.split else "ckc.dev/role=controller",
    }
    if config.checkout:
        values["CKC_CHECKOUT_LAB"] = "1"
    return values


def write_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(text)
            stream.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def configure_operator_kubectl(config: LabConfig) -> None:
    kubeconfig = config.lab_root / "config/kubeconfig"
    if not kubeconfig.is_file():
        return

    home = Path.home()
    shell_config = home / ".config/ckc-lab/kubectl.sh"
    kubeconfig_arg = shlex.quote(str(kubeconfig))
    write_atomic(shell_config, (
        "# Managed by lab setup.\n"
        'if [[ -z "${KUBECONFIG:-}" && ! -e "$HOME/.kube/config" && ! -L "$HOME/.kube/config"'
        f" && -r {kubeconfig_arg} ]]; then\n"
        f"  export KUBECONFIG={kubeconfig_arg}\n"
        "fi\n"
    ))
    bashrc = home / ".bashrc"
    hook = '  . "$HOME/.config/ckc-lab/kubectl.sh"'
    contents = bashrc.read_text(encoding="utf-8") if bashrc.exists() else ""
    if hook not in contents.splitlines():
        with bashrc.open("a", encoding="utf-8") as stream:
            stream.write(
                '\n# Load the lab kubeconfig for interactive kubectl.\n'
                'if [[ -r "$HOME/.config/ckc-lab/kubectl.sh" ]]; then\n'
                f"{hook}\n"
                "fi\n"
            )
    print(f"Lab kubeconfig: {kubeconfig}. For this shell, run: source {shlex.quote(str(shell_config))}")


def environment_text(config: LabConfig) -> str:
    return "".join(f"{key}={shlex.quote(value)}\n" for key, value in lab_environment(config).items())


def write_compatibility_environment(config: LabConfig) -> Path:
    path = config.path.parent / "lab.env"
    write_atomic(path, environment_text(config))
    return path


def runtime_target(config: LabConfig) -> str:
    node = config.infra
    return f"{config.runtime_user}@{node.ssh_host}"


def install_telegram_environment(config: LabConfig, *, dry_run: bool) -> None:
    source = config.telegram_env.resolve()
    if not source.is_file():
        print(f"Telegram notifications are not configured; file not found: {source}")
        return
    target = runtime_target(config)
    destination = config.lab_root / "config/telegram.env"
    if config.checkout:
        if not dry_run:
            with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as stream:
                temporary = Path(stream.name)
                try:
                    stream.write(source.read_bytes())
                    stream.close()
                    temporary.replace(destination)
                finally:
                    temporary.unlink(missing_ok=True)
        return
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    if not dry_run:
        remote_digest = capture([
            "ssh", "-o", "BatchMode=yes", target,
            f"sha256sum '{destination}' 2>/dev/null | awk '{{print $1}}'",
        ], check=False).stdout.strip()
        if remote_digest == digest:
            print("Telegram environment is already current; no secret transferred.")
            return
    command = [
        "ssh", target,
        f"umask 077; cat > '{destination}.tmp' && mv '{destination}.tmp' '{destination}'",
    ]
    print("+ " + shlex.join(command) + " < [telegram environment redacted]")
    if not dry_run:
        subprocess.run(command, input=source.read_text(encoding="utf-8"), text=True, check=True)


def up_command(args: argparse.Namespace) -> int:
    config = load_config(args.config.resolve())
    if config.checkout and not args.dry_run:
        clean_head(REPO_ROOT)
    repair_images = config.checkout and (config.lab_root / PENDING_WORKER_CONFIG).is_file()
    environment_path = config.lab_root / "lab.env" if repair_images else write_compatibility_environment(config)
    command = [str(UPDATE_SCRIPT)]
    if repair_images:
        command.append("--repair-images")
    if args.force_rebuild:
        command.append("--force-rebuild")
    if config.checkout:
        command = [str(SCRIPT_DIR.parent / "assets/bin/with-docker-group.sh"), *command]
    environment = {**os.environ, "CKC_LAB_ENV": str(environment_path)}
    print("+ " + shlex.join(command))
    if not args.dry_run:
        subprocess.run(command, check=True, env=environment)
    if not repair_images:
        install_telegram_environment(config, dry_run=args.dry_run)
    return 0


def resolve_repository_experiment(value: Path) -> Path:
    catalog = (REPO_ROOT / "demo/infra/experiments").resolve()
    candidate = value.resolve()
    if not candidate.is_file():
        candidate = (catalog / value).resolve()
    if candidate.suffix != ".yaml" or not candidate.is_file() or candidate.parent != catalog:
        raise ValueError(f"experiment must be a YAML file from {catalog}: {value}")
    return candidate


def managed_command(config: LabConfig, action: str) -> list[str]:
    entrypoint = config.lab_root / "libexec/experiment-service.py"
    if config.checkout:
        installed = config.lab_root / INSTALLED_EXPERIMENT_SERVICE
        if action == "start" or installed.is_file():
            entrypoint = installed
        return ["env", f"LAB_ROOT={config.lab_root}", str(entrypoint), action]
    path = shlex.quote(str(entrypoint))
    missing = shlex.quote("The installed lab needs an update. Run 'lab up' before managing experiments.")
    return [
        "ssh", "-o", "BatchMode=yes", runtime_target(config),
        f"if [ ! -x {path} ]; then printf '%s\\n' {missing} >&2; exit 1; fi\n"
        f"LAB_ROOT={shlex.quote(str(config.lab_root))} exec {path} {shlex.quote(action)}",
    ]


def managed_unit_properties(config: LabConfig) -> tuple[dict[str, str], dict[str, Any], dict[str, Any]]:
    result = subprocess.run(managed_command(config, "status"), check=True, text=True, stdout=subprocess.PIPE)
    properties, request, progress = json.loads(result.stdout)
    return properties, request, progress


def parse_utc(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None


def compact_duration(seconds: float) -> str:
    value = max(0, int(seconds))
    hours, remainder = divmod(value, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours}h {minutes:02d}m" if hours else f"{minutes}m {secs:02d}s"


def print_managed_status(config: LabConfig, *, json_output: bool = False) -> int:
    properties, request, progress = managed_unit_properties(config)
    active_state = properties.get("ActiveState", "unknown")
    systemd_result = properties.get("Result", "unknown")
    result = systemd_result
    queue = request.get("queue")
    if queue:
        entries = queue["experiments"]
        queue = {
            **queue,
            "total": len(entries),
            "succeeded": sum(entry["status"] == "succeeded" for entry in entries),
        }
        if systemd_result == "success":
            result = {"failed": "exit-code", "cancelled": "cancelled"}.get(queue["status"], "success")
            if queue["status"] == "succeeded" and active_state in {"active", "deactivating"}:
                result = "finishing"
    elif systemd_result == "success" and progress.get("status") == "cancelled":
        result = "cancelled"
    cpu_restoration = (queue or {}).get("cpu_restoration") or (progress.get("details") or {}).get("cpu_restoration")
    document = {
        "host": config.infra.host,
        "runtime_user": config.runtime_user,
        "experiment": request.get("experiment"),
        "requested_at": request.get("requested_at"),
        "env": request.get("env", []),
        "active_state": active_state,
        "sub_state": properties.get("SubState", "unknown"),
        "result": result,
        "systemd_result": systemd_result,
        "exit_code": properties.get("ExecMainStatus", ""),
        "started_at": properties.get("ExecMainStartTimestamp", ""),
        "ended_at": properties.get("ExecMainExitTimestamp", ""),
        "progress": progress,
        "queue": queue,
    }
    if cpu_restoration:
        document["cpu_restoration"] = cpu_restoration
        if queue and queue["status"] == "failed" and cpu_restoration["status"] == "failed":
            document["exit_code"] = str(queue["exit_code"])
    if json_output:
        print(json.dumps(document, indent=2))
        return 0
    if not queue or queue["total"] == 1:
        print(f"experiment:   {document['experiment'] or 'none'}")
    print(f"environment:  internal-lab on {document['host']} as {document['runtime_user']}")
    print(f"state:        {document['active_state']} ({document['sub_state']})")
    print(f"result:       {document['result']}")
    if queue:
        total = queue["total"]
        print(f"queue:        {queue['succeeded']}/{total} succeeded ({queue['status']})")
        if queue.get("error"):
            print(f"error:        {queue['error']}")
        if (index := queue["current_index"]) is not None:
            print(f"current:      {index}/{total} — {entries[index - 1]['experiment']}")
        elif queue["exit_code"] is not None:
            for index, entry in enumerate(entries, start=1):
                status = entry["status"].replace("_", " ")
                code = entry["exit_code"]
                detail = "" if code is None else f" (exit {code})"
                print(f"              {index}/{total} — {entry['experiment']}: {status}{detail}")
        else:
            progress = {}
    if progress.get("label"):
        print(f"step:         {progress['label']}")
    target = progress.get("target")
    if isinstance(target, dict) and target:
        position = f"{target.get('index', '?')}/{target.get('total', '?')}"
        print(f"target:       {position} — {target.get('name') or 'unknown'}")
        target_started = parse_utc(target.get("started_at"))
        if target_started:
            target_end = (
                parse_utc(progress.get("ended_at"))
                if progress.get("status") != "active"
                else None
            ) or datetime.now(timezone.utc)
            elapsed = (target_end - target_started).total_seconds()
            print(f"elapsed:      {compact_duration(elapsed)}")
            expected = target.get("expected_duration_seconds")
            if progress.get("step") == "running_target" and expected is not None:
                print(f"target ETA:   {compact_duration(max(0, float(expected) - elapsed))}")
    elif (progress_started := parse_utc(progress.get("started_at"))):
        progress_end = parse_utc(progress.get("ended_at")) or datetime.now(timezone.utc)
        print(f"elapsed:      {compact_duration((progress_end - progress_started).total_seconds())}")
    details = progress.get("details")
    if progress.get("step") == "draining" and isinstance(details, dict):
        lag = details.get("lag")
        print(f"consumer lag: {'unknown' if lag is None else lag}")
    if cpu_restoration:
        status = cpu_restoration["status"]
        if status == "failed" and queue and queue["status"] in {"running", "cancelling"}:
            status = "retry pending"
        print(f"CPU restore:  {status}")
        if cpu_restoration.get("initial_error"):
            print(f"  first attempt: {cpu_restoration['initial_error']}")
        if cpu_restoration.get("error"):
            print(f"  error: {cpu_restoration['error']}")
    if document["exit_code"]:
        print(f"exit code:    {document['exit_code']}")
    if document["started_at"]:
        print(f"started:      {document['started_at']}")
    if document["ended_at"]:
        print(f"ended:        {document['ended_at']}")
    return 0


def experiment_start_command(args: argparse.Namespace) -> int:
    from experiment_test import validate_internal_lab_experiments

    config = load_config(args.config.resolve())
    if config.checkout and not args.dry_run:
        clean_head(REPO_ROOT)
        require_finished_worker_setup(config)
        if not (config.lab_root / INSTALLED_EXPERIMENT_SERVICE).is_file():
            raise ValueError("The installed systemd service needs an update. Run 'lab up' before submitting a checkout experiment.")
    experiments = [resolve_repository_experiment(value) for value in args.experiments]
    validate_internal_lab_experiments(experiments)
    invalid_env = next((value for value in args.env if not ENV_OVERRIDE_PATTERN.fullmatch(value)), None)
    if invalid_env is not None:
        raise ValueError(f"experiment environment override must use UPPER_SNAKE_CASE=value: {invalid_env!r}")
    if not args.no_update:
        up_command(argparse.Namespace(config=args.config, dry_run=args.dry_run, force_rebuild=False))
    request = {
        "version": 2,
        "experiment": experiments[0].name,
        "experiments": [experiment.name for experiment in experiments],
        "environment": "internal-lab",
        "host": config.infra.host,
        "requested_at": datetime.now(timezone.utc).isoformat(),
        "requested_by": getpass.getuser(),
        "env": list(args.env),
        "skip_archives": bool(args.skip_archives),
    }
    if args.notify_hook:
        request["notify_hook"] = str(args.notify_hook.resolve())
    command = managed_command(config, "start")
    print("+ " + shlex.join(command), flush=True)
    if args.dry_run:
        return 0
    subprocess.run(command, input=json.dumps(request), check=True, text=True)
    return print_managed_status(config)


def experiment_status_command(args: argparse.Namespace) -> int:
    return print_managed_status(load_config(args.config.resolve()), json_output=args.json)


def experiment_logs_command(args: argparse.Namespace) -> int:
    config = load_config(args.config.resolve())
    command = ["tail"] if config.checkout else ["ssh", "-o", "BatchMode=yes", runtime_target(config), "tail"]
    if args.follow:
        command.append("-f")
    command.extend(["-n", str(args.lines), str(config.lab_root / "logs/managed-experiment.log")])
    run(command)
    return 0


def experiment_stop_command(args: argparse.Namespace) -> int:
    config = load_config(args.config.resolve())
    run(managed_command(config, "stop"))
    return print_managed_status(config)


def require_finished_worker_setup(config: LabConfig) -> None:
    if config.path.with_name(PENDING_WORKER_CONFIG).exists():
        raise ValueError("Worker setup is pending. Run 'lab setup' to finish before starting an experiment.")


@contextmanager
def worker_setup_lock(config: LabConfig):
    directory = config.lab_root / "state/experiment"
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / "control.lock").open("a") as control, (directory / "runner.lock").open("a") as runner:
        try:
            for lock in (control, runner):
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ValueError("Wait for the current experiment or lab update to finish before adding a worker") from error
        environment = {**os.environ, "XDG_RUNTIME_DIR": os.environ.get("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")}
        active = subprocess.check_output(
            ["systemctl", "--user", "show", "--property=ActiveState", "--value", "ckc-experiment.service"],
            env=environment, text=True,
        ).strip()
        if active not in {"inactive", "failed"}:
            raise ValueError("Stop the active experiment queue before adding a worker")
        yield


def worker_candidate(config: LabConfig) -> dict[str, Any]:
    host = prompt("Worker SSH host", "")
    admin_user = prompt("Worker SSH user", getpass.getuser())
    address = prompt("Worker IPv4 address on the lab network", default_lab_address(host) if host else "")
    node_name = prompt("Worker Kubernetes node name", host)
    link = prompt("Worker link (direct/lan)", "lan").lower()
    frequency = int(prompt("Worker CPU frequency in kHz (0 keeps the system policy)", "2000000"))
    document = yaml.safe_load(config.path.read_text(encoding="utf-8"))
    document["topology"] = "split-application"
    document.setdefault("network", {})["application_link"] = link
    document["runtime"]["worker_cpu_khz"] = frequency
    document["nodes"][config.infra.name]["roles"].remove("application")
    document["nodes"]["application"] = {
        "host": host, "admin_user": admin_user, "lab_address": address, "k3s_name": node_name,
        "roles": ["k3s-agent", "application"],
    }
    return document


def verify_worker_registry(config: LabConfig, image: str) -> None:
    node = config.application
    kubectl = ["kubectl", "--kubeconfig", str(config.lab_root / "config/kubeconfig")]
    resource = f"node/{node.k3s_name}"
    run([*kubectl, "wait", "--for=create", resource, "--timeout=120s"])
    run([*kubectl, "wait", "--for=condition=Ready", resource, "--timeout=180s"])
    info = json.loads(capture([*kubectl, "get", "node", node.k3s_name, "-o", "json"]).stdout)
    if not any(address["type"] == "InternalIP" and address["address"] == node.lab_address
               for address in info["status"].get("addresses", [])):
        raise ValueError(f"Node {node.k3s_name} has no InternalIP {node.lab_address}")
    if info["metadata"].get("labels", {}).get("ckc.dev/role") != "application":
        raise ValueError(f"Node {node.k3s_name} is missing the application role label")

    pod = {
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "ckc-worker-registry-check", "labels": {"ckc.dev/component": "worker-registry-check"}},
        "spec": {
            "nodeSelector": {"kubernetes.io/hostname": node.k3s_name, "ckc.dev/role": "application"},
            "restartPolicy": "Never", "activeDeadlineSeconds": 150,
            "containers": [{
                "name": "registry-check", "image": image, "imagePullPolicy": "Always", "command": ["/bin/true"],
            }],
        },
    }
    kube = [*kubectl, "-n", "ckc-perf"]
    resource = "pod/ckc-worker-registry-check"
    run([*kube, "delete", resource, "--ignore-not-found", "--timeout=60s"])
    subprocess.run([*kube, "create", "-f", "-"], input=json.dumps(pod), text=True, check=True)
    try:
        run([*kube, "wait", "--for=jsonpath={.status.phase}=Succeeded", resource, "--timeout=150s"])
        status = json.loads(capture([*kube, "get", resource, "-o", "json"]).stdout)
        if status["spec"]["nodeName"] != node.k3s_name or not status["status"]["containerStatuses"][0].get("imageID"):
            raise ValueError(f"Registry probe did not record an image on {node.k3s_name}")
    except subprocess.CalledProcessError:
        subprocess.run([*kube, "describe", resource], check=False)
        raise
    finally:
        subprocess.run([*kube, "delete", resource, "--ignore-not-found", "--wait=false"], check=False)


def save_hardware_snapshot(config: LabConfig) -> None:
    controller = config.infra
    worker = config.application
    snapshot = collect_hardware_snapshot(
        (controller.k3s_name, controller.lab_address),
        (worker.k3s_name, worker.lab_address) if config.split else None,
        worker_target=f"{worker.admin_user}@{worker.ssh_host}" if config.split else None,
        link_type=config.application_link,
        worker_cpu_khz=config.worker_cpu_khz if config.split else 0,
    )
    path = config.lab_root / SNAPSHOT_PATH
    write_atomic(path, json.dumps(snapshot, indent=2) + "\n")
    print(f"Hardware snapshot from {snapshot['captured_at']} saved to {path}")


def hardware_refresh_command(args: argparse.Namespace) -> int:
    config = load_config(args.config.resolve())
    if not config.checkout:
        raise ValueError("Hardware refresh requires a checkout lab.")
    with worker_setup_lock(config):
        config = load_config(config.path)
        if config.path.with_name(PENDING_WORKER_CONFIG).is_file():
            raise ValueError("Worker setup is pending. Run 'lab setup' to finish and capture the hardware snapshot.")
        save_hardware_snapshot(config)
    return 0


def add_checkout_worker(config: LabConfig, *, dry_run: bool) -> int:
    pending = config.path.with_name(PENDING_WORKER_CONFIG)
    if dry_run:
        print("Would configure the controller peer, join the worker, and verify a registry pull before saving the topology.")
        return 0
    with worker_setup_lock(config):
        address = registry_address(config.infra.lab_address)
        image = bindings(config.lab_root, address)["LAB_IMAGE_STUBS"]
        digest = image.rsplit("@", 1)[1]
        if manifest_digest(address, "demo-stubs", digest) != digest:
            raise ValueError("The published stubs image is missing. Run 'lab up' and then retry 'lab setup'.")
        token = config.lab_root / "config/k3s-join-token"
        if not token.is_file():
            raise ValueError("The controller join token is missing. Finish the controller setup first.")
        if pending.is_file():
            print(f"Resuming worker setup from {pending}")
        else:
            with tempfile.TemporaryDirectory(dir=config.path.parent) as directory:
                # Validate before saving a resumable request.
                candidate = Path(directory) / "lab.yaml"
                candidate.write_text(yaml.safe_dump(worker_candidate(config), sort_keys=False), encoding="utf-8")
                load_config(candidate)
                candidate.replace(pending)
        proposed = load_config(pending)
        print_plan(proposed)
        worker = proposed.application
        if proposed.application_link == "direct":
            print("Changing the controller's Flannel interface will restart k3s.service.", flush=True)
        run(["sudo", "bash", str(SCRIPT_DIR / "configure-controller-peer.sh"), str(config.lab_root),
             worker.lab_address, proposed.application_link])
        # A previous Flannel restart may have left the API down until the helper retries it.
        result = capture(["kubectl", "--kubeconfig", str(config.lab_root / "config/kubeconfig"), "version", "-o", "json"])
        version = json.loads(result.stdout).get("serverVersion", {}).get("gitVersion", "")
        if not isinstance(version, str) or not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+(?:-[A-Za-z0-9.-]+)?\+k3s[0-9]+", version):
            raise ValueError(f"Could not determine the controller's exact k3s release: {version!r}")
        bootstrap_node(proposed, worker, None, node_role="agent", token_file=token, dry_run=False, k3s_version=version)
        verify_worker_registry(proposed, image)
        save_hardware_snapshot(proposed)
        environment = environment_text(proposed)
        write_atomic(config.lab_root / "lab.env", environment)
        write_atomic(config.lab_root / "config/lab.env", environment)
        pending.replace(config.path)
    print(f"Worker {worker.k3s_name} joined the lab and pulled the published image. Topology saved.")
    return 0


def setup_command(args: argparse.Namespace) -> int:
    if not args.dry_run and (not args.config.exists() or load_config(args.config.resolve()).checkout):
        clean_head(REPO_ROOT)
    fresh = not args.config.exists()
    add_worker = getattr(args, "add_worker", False)
    if fresh:
        init_args = argparse.Namespace(
            config=args.config, force=False, non_interactive=False, checkout=True, lab_address="",
            telegram_env=str(Path.home() / ".config/ckc-lab/telegram.env"),
            performance_cpu_khz=None,
        )
        init_command(init_args)
        add_worker = add_worker or getattr(init_args, "add_worker", False)
    config = load_config(args.config.resolve())
    if config.checkout and not config.split and not fresh:
        pending = config.path.with_name(PENDING_WORKER_CONFIG).is_file()
        if pending or add_worker or (sys.stdin.isatty() and prompt("Add a worker to this lab? (yes/no)", "no").lower() in {"y", "yes"}):
            if not args.dry_run:
                configure_operator_kubectl(config)
            return add_checkout_worker(config, dry_run=args.dry_run)
    if config.checkout and config.split:
        print_plan(config)
        if not args.dry_run:
            configure_operator_kubectl(config)
            hardware_refresh_command(args)
        return up_command(argparse.Namespace(config=args.config, dry_run=args.dry_run, force_rebuild=False))
    bootstrap_command(argparse.Namespace(config=args.config, dry_run=args.dry_run))
    if config.checkout and not args.dry_run:
        configure_operator_kubectl(config)
        hardware_refresh_command(args)
    result = up_command(argparse.Namespace(config=args.config, dry_run=args.dry_run, force_rebuild=False))
    if result == 0 and add_worker and config.checkout:
        return add_checkout_worker(config, dry_run=args.dry_run)
    return result


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description="Configure and deploy the CKC internal lab.")
    root.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    commands = root.add_subparsers(dest="command", required=True)
    commands.add_parser("help", help="Show the lab commands.")
    initialize = commands.add_parser("init", help="Create a validated local lab configuration.")
    initialize.add_argument("--force", action="store_true")
    initialize.add_argument("--non-interactive", action="store_true")
    initialize.add_argument("--checkout", action="store_true", help="Configure a single-host lab in this checkout.")
    initialize.add_argument("--host", default="local")
    initialize.add_argument("--admin-user", default=getpass.getuser())
    initialize.add_argument("--lab-address", default="")
    initialize.add_argument("--runtime-user", default="ckc-lab")
    initialize.add_argument("--lab-root", default="/opt/ckc-lab")
    initialize.add_argument("--public-key", default=str(default_public_key()))
    initialize.add_argument("--telegram-env", default=str(Path.home() / ".config/ckc-lab/telegram.env"))
    initialize.add_argument("--performance-cpu-khz", type=int)
    initialize.add_argument("--topology", choices=("single-host", "split-application"), default="single-host")
    initialize.add_argument("--application-host", default="")
    initialize.add_argument("--application-admin-user", default=getpass.getuser())
    initialize.add_argument("--application-lab-address", default="")
    initialize.add_argument("--application-k3s-name", default="")
    initialize.add_argument("--application-link", choices=("direct", "lan"), default="lan")
    initialize.set_defaults(handler=init_command)
    bootstrap = commands.add_parser("bootstrap", help="Prepare the host through one privileged operation.")
    bootstrap.add_argument("--dry-run", action="store_true")
    bootstrap.set_defaults(handler=bootstrap_command)
    up = commands.add_parser("up", help="Build, synchronize, and deploy the configured lab as the runtime user.")
    up.add_argument("--force-rebuild", action="store_true")
    up.add_argument("--dry-run", action="store_true")
    up.set_defaults(handler=up_command)
    setup = commands.add_parser("setup", help="Run init when needed, then bootstrap and deploy.")
    setup.add_argument("--dry-run", action="store_true")
    setup.add_argument("--add-worker", action="store_true", help="Add a worker to the checkout lab.")
    setup.set_defaults(handler=setup_command)
    hardware = commands.add_parser("hardware", help="Manage the checkout lab hardware snapshot.")
    hardware_commands = hardware.add_subparsers(dest="hardware_command", required=True)
    refresh = hardware_commands.add_parser("refresh", help="Capture hardware and network information from the configured hosts.")
    refresh.set_defaults(handler=hardware_refresh_command)
    experiment = commands.add_parser("experiment", help="Manage the detached internal-lab experiment service.")
    experiment_commands = experiment.add_subparsers(dest="experiment_command", required=True)
    start = experiment_commands.add_parser("start", help="Start detached experiments in the given order.")
    start.add_argument("experiments", nargs="+", type=Path)
    start.add_argument("--env", action="append", default=[])
    start.add_argument("--notify-hook", type=Path)
    start.add_argument("--skip-archives", action="store_true")
    start.add_argument("--no-update", action="store_true")
    start.add_argument("--dry-run", action="store_true")
    start.set_defaults(handler=experiment_start_command)
    status = experiment_commands.add_parser("status", help="Show the current or most recent experiment state.")
    status.add_argument("--json", action="store_true")
    status.set_defaults(handler=experiment_status_command)
    logs = experiment_commands.add_parser("logs", help="Read the managed experiment service log.")
    logs.add_argument("-n", "--lines", type=int, default=100)
    logs.add_argument("-f", "--follow", action="store_true")
    logs.set_defaults(handler=experiment_logs_command)
    stop = experiment_commands.add_parser("stop", help="Cancel the queue and gracefully stop its current experiment.")
    stop.set_defaults(handler=experiment_stop_command)
    return root


def main(argv: Sequence[str] | None = None) -> int:
    root = parser()
    args = root.parse_args(argv)
    if args.command == "help":
        root.print_help()
        return 0
    if yaml is None:
        print("PyYAML is required. Run lab setup or install python3-yaml.", file=sys.stderr)
        return 1
    try:
        return int(args.handler(args))
    except (FileNotFoundError, FileExistsError, ValueError, subprocess.CalledProcessError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
