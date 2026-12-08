"""Create disposable migration fixtures using the previous standard release's frozen code."""
import argparse
import importlib.abc
import importlib.util
import json
import os
from pathlib import Path
import sys

from PyInstaller.archive.readers import CArchiveReader


ROOT = Path(__file__).resolve().parents[1]


class ReleasedModules(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def __init__(self, executable):
        archive = CArchiveReader(str(executable))
        member = next(name for name, row in archive.toc.items() if row[-1] == "z")
        self.modules = archive.open_embedded_archive(member)
        self.archive = archive

    def find_spec(self, fullname, path=None, target=None):
        if fullname != "aq_next" and not fullname.startswith("aq_next."):
            return None
        if fullname not in self.modules.toc:
            raise ModuleNotFoundError(fullname)
        package = self.modules.toc[fullname][0] == 1
        location = ROOT / "src" / Path(*fullname.split("."))
        return importlib.util.spec_from_file_location(
            fullname, location / "__init__.py" if package else location.with_suffix(".py"), loader=self,
            submodule_search_locations=[str(location)] if package else None,
        )

    def create_module(self, spec):
        return None

    def exec_module(self, module):
        exec(self.modules.extract(module.__name__), module.__dict__)


def seed(previous, mode, profile):
    manifest = json.loads((previous / "build-manifest.json").read_bytes())
    loader = ReleasedModules(previous / manifest["executable"])
    sys.meta_path.insert(0, loader)
    sys.path.insert(0, str(ROOT / "tests"))
    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.personal_weixin import PersonalWeixin
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
    from aq_next.persistence.profile_lease import ProfileLease

    account = "sandbox-default"
    if mode == "assembled":
        from aq_next.paper_account import initialize_account
        from aq_next.paper_account_assembly import assemble_account_siblings
        from aq_next.paper_account_config import save_account_configuration
        from test_paper_account_assembly import _config_payload

        with ProfileLease.acquire(profile) as lease:
            initialize_account(profile, lease, command_key="release-gate-genesis", initial_cash="88000.00",
                               precommit_guard=lambda: None)
            save_account_configuration(profile, profile_lease=lease, command_key="release-gate-config",
                                       configuration=_config_payload())
            result = assemble_account_siblings(profile, lease, command_key="release-gate-assembly")
            if result["status"] != "ASSEMBLED":
                raise RuntimeError("UPGRADE_FIXTURE_ASSEMBLY_FAILED")
            account = result["account_id"]

    sandbox = LocalSandboxStore(profile, account)
    sandbox.enable(initial_cash="75321.00")
    SandboxMultiAgentStore(profile, account).add_watchlist_items([{"symbol": "002023.SZ"}])
    with ProfileLease.acquire(profile) as lease:
        bridge = PersonalWeixin(profile, lease)
        bridge.manage("enable", {"notifications_enabled": False}, "http://127.0.0.1:8701", account, lambda: ())
    if mode == "assembled":
        # Persist a channel extension record whose name the core backup code cannot anticipate,
        # plus real npm-style rebuildable Weixin cache files and a Windows directory junction under tmp/.
        from aq_next.personal_weixin_runtime import WeixinManagedRuntime
        import subprocess
        with ProfileLease.acquire(profile) as lease:
            runtime = WeixinManagedRuntime(bridge.connection_file, account, lease)
            extension = runtime.state_dir / "channel-extension" / "sync-cursor.json"
            extension.parent.mkdir(parents=True, exist_ok=True)
            extension.write_text('{"cursor":"isolated-release-check"}', encoding="utf-8")
            (runtime.state_dir / "openclaw.json").write_text('{"rebuildable":true}', encoding="utf-8")
            ref_cache = runtime.state_dir / "openclaw-weixin" / "ref-messages.sqlite-wal"
            ref_cache.parent.mkdir(parents=True, exist_ok=True)
            ref_cache.write_bytes(b"rebuildable-wal")
            if os.name == "nt":
                link = runtime.state_dir / "tmp" / "plugin-captures" / "build" / "node_modules" / "openclaw"
                target = profile.parent / "seed-junction-target"
                link.parent.mkdir(parents=True, exist_ok=True)
                target.mkdir(parents=True, exist_ok=True)
                created = subprocess.run(
                    ["cmd", "/c", "mklink", "/J", str(link), str(target)],
                    capture_output=True, text=True, check=False,
                )
                if created.returncode != 0:
                    raise RuntimeError("UPGRADE_FIXTURE_JUNCTION_FAILED")
    else:
        asset = next((key for key in loader.archive.toc
                      if key.replace("\\", "/") == "aq_next/static/assets/miniqmt_execution_quotes.py.txt"), None)
        if asset is not None:
            namespace = {"__name__": "release_fixture"}
            exec(compile(loader.archive.extract(asset), str(asset), "exec"), namespace)
            namespace["main"](["--profile", str(profile), "authorize", "--symbols", "002023.SZ",
                               "--quantity-unit", "SHARE", "--confirm-market-data-license"])
    if (profile / "paper-profile.json").exists():
        raise RuntimeError("UPGRADE_FIXTURE_EXPECTED_LEGACY_IDENTITY")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("previous_package", type=Path)
    parser.add_argument("mode", choices=("sandbox", "assembled"))
    args = parser.parse_args()
    profile = Path(os.environ["AQ_NEXT_DATA_DIR"]).resolve() / "profile"
    if not (profile.is_relative_to(ROOT / "dist") or profile.is_relative_to(ROOT / ".pytest_cache")):
        parser.error("fixture must be in the isolated release workspace")
    profile.mkdir(parents=True, exist_ok=False)
    seed(args.previous_package.resolve(), args.mode, profile)


if __name__ == "__main__":
    main()
