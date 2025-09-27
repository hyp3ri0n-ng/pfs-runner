#!/usr/bin/env python3
"""
ff.py — single-file, symbol-free Fabric runner with a tiny DSL.
(Think: make/just feel, but over SSH, with live streaming.)

Why Fabric?
- pyinfra CLI was picky about module file paths; Fabric gives us direct control.
- We keep the same human DSL & task loader (describe/include), plus env= / hosts= UX.
- Runs tasks in parallel across hosts with real-time, prefixed output.

Install
  pip install "fabric>=3.2,<4"

Usage
  ff list
  ff [env=prod]* [hosts=..|host=..]* [user=..] [port=..] [sudo=true] [sudo_user=..] <task> [more_tasks...]

Examples
  ff list
  ff env=prod update
  ff hosts=ubuntu@10.0.0.5:22,punk@10.4.4.4:24 bootstrap
  ff host=ubuntu@10.0.0.5:22 host=punk@10.4.4.4:24 web
"""

import os
import re
import sys
import shlex
import getpass
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List, Dict, Callable, Tuple, Optional

from fabric import Connection

# ---------- CONFIG ----------
PFY_FILE = os.environ.get("PFY_FILE", "Pfyfile.pf")

ENV_MAP: Dict[str, List[str] | str] = {
    "local": ["@local"],  # special local target
    "prod": [
        "ubuntu@10.0.0.5:22",
        "punk@10.4.4.4:24",
    ],
    "staging": "staging@10.1.2.3:22,staging@10.1.2.4:22",
}

# ---------- Pfyfile discovery ----------
def _find_pfyfile(start_dir: Optional[str] = None) -> str:
    pf_hint = os.environ.get("PFY_FILE", "Pfyfile.pf")
    if os.path.isabs(pf_hint):
        return pf_hint
    cur = os.path.abspath(start_dir or os.getcwd())
    while True:
        candidate = os.path.join(cur, pf_hint)
        if os.path.exists(candidate):
            return candidate
        parent = os.path.dirname(cur)
        if parent == cur:
            return os.path.join(os.getcwd(), pf_hint)
        cur = parent

# ---------- DSL (include + describe) ----------
class Task:
    def __init__(self, name: str):
        self.name = name
        self.lines: List[str] = []
        self.description: Optional[str] = None
    def add(self, line: str): self.lines.append(line)

def _read_text_file(path: str) -> str:
    with open(path, "r", encoding="utf-8") as f:
        return f.read()

def _expand_includes_from_text(text: str, base_dir: str, visited: set[str]) -> str:
    out_lines: List[str] = []
    inside_task = False
    for raw in text.splitlines():
        line = raw.rstrip("\n")
        stripped = line.strip()
        if stripped.startswith("task "):
            inside_task = True
            out_lines.append(line); continue
        if stripped == "end":
            inside_task = False
            out_lines.append(line); continue
        if not inside_task and stripped.startswith("include "):
            try:
                toks = shlex.split(stripped)
            except ValueError:
                toks = stripped.split()
            if len(toks) >= 2:
                inc_path = toks[1]
                inc_full = inc_path if os.path.isabs(inc_path) else os.path.join(base_dir, inc_path)
                inc_full = os.path.normpath(inc_full)
                if inc_full in visited:
                    continue
                if not os.path.exists(inc_full):
                    print(f"[warn] include file not found: {inc_full}", file=sys.stderr)
                    continue
                visited.add(inc_full)
                inc_text = _read_text_file(inc_full)
                inc_expanded = _expand_includes_from_text(inc_text, os.path.dirname(inc_full), visited)
                out_lines.append(f"# --- begin include: {inc_full} ---")
                out_lines.append(inc_expanded)
                out_lines.append(f"# --- end include: {inc_full} ---")
                continue
        out_lines.append(line)
    return "\n".join(out_lines) + ("\n" if out_lines and not out_lines[-1].endswith("\n") else "")

def _load_pfy_source_with_includes() -> str:
    pfy_resolved = _find_pfyfile()
    if os.path.exists(pfy_resolved):
        base_dir = os.path.dirname(os.path.abspath(pfy_resolved)) or "."
        visited: set[str] = {os.path.abspath(pfy_resolved)}
        main_text = _read_text_file(pfy_resolved)
        return _expand_includes_from_text(main_text, base_dir, visited)
    return PFY_EMBED

def parse_pfyfile_text(text: str) -> Dict[str, Task]:
    tasks: Dict[str, Task] = {}
    cur: Optional[Task] = None
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"): continue
        if line.startswith("task "):
            name = line.split(None, 1)[1].strip()
            if not name: raise ValueError("Task name missing.")
            cur = Task(name); tasks[name] = cur; continue
        if line == "end":
            cur = None; continue
        if cur is None: continue
        if line.startswith("describe "):
            if cur.description is None:
                cur.description = line.split(None, 1)[1].strip()
            continue
        cur.add(line)
    return tasks

def list_dsl_tasks_with_desc() -> List[Tuple[str, Optional[str]]]:
    src = _load_pfy_source_with_includes()
    tasks = parse_pfyfile_text(src)
    return [(t.name, t.description) for t in tasks.values()]

# Embedded tasks if no Pfyfile.pf exists
PFY_EMBED = r"""
task include_demo
  describe Shows that this file is active even without Pfyfile.pf
  shell echo "Include demo task ran."
end

task bootstrap
  describe Base packages and folder
  shell sudo apt -y update
  shell sudo apt -y install curl git htop
  shell sudo install -d -m 0755 /opt/pf
end

task web
  describe Install & start nginx
  packages install nginx
  copy ./nginx.conf /etc/nginx/nginx.conf mode=0644
  service enable nginx
  service start nginx
end
"""

# ---------- Hosts parsing ----------
def _normalize_hosts(spec) -> List[str]:
    if spec is None: return []
    if isinstance(spec, list):
        out: List[str] = []
        for s in spec:
            if isinstance(s, list):
                out.extend(_normalize_hosts(s))
            else:
                out.extend([t.strip() for t in str(s).split(",") if t.strip()])
        return out
    return [t.strip() for t in str(spec).split(",") if t.strip()]

def _merge_env_hosts(env_names: List[str]) -> List[str]:
    merged: List[str] = []
    for name in env_names:
        if name not in ENV_MAP:
            print(f"[warn] env '{name}' not in ENV_MAP, skipping.", file=sys.stderr)
            continue
        merged.extend(_normalize_hosts(ENV_MAP[name]))
    return merged

def _dedupe_preserve_order(items: List[str]) -> List[str]:
    seen = set(); out = []
    for it in items:
        if it not in seen: seen.add(it); out.append(it)
    return out

# ---------- Executors (Fabric) ----------
def _split_kv(args: List[str]):
    pos, kv = [], {}
    for a in args:
        if "=" in a:
            k, v = a.split("=", 1)
            kv[k] = v
        else:
            pos.append(a)
    return pos, kv

def _parse_host(h: str, default_user: Optional[str], default_port: Optional[str]):
    # formats: user@host:port | user@host | host:port | host | @local
    if h == "@local":
        return {"local": True}
    user = default_user
    port = default_port
    host = h
    if "@" in host:
        user, host = host.split("@", 1)
    if ":" in host:
        host, port = host.split(":", 1)
    return {"local": False, "user": user, "host": host, "port": int(port) if port else None}

def _c_for(spec, sudo: bool, sudo_user: Optional[str]):
    if spec.get("local"):
        return None  # we'll run locally
    connect_kwargs = {}
    return Connection(
        host=spec["host"],
        user=spec["user"],
        port=spec["port"] if spec["port"] else 22,
        connect_kwargs=connect_kwargs,
    ), sudo, sudo_user

def _run_local(cmd: str):
    # Stream local output
    import subprocess
    p = subprocess.Popen(cmd, shell=True)
    return p.wait()

def _sudo_wrap(cmd: str, sudo_user: Optional[str]) -> str:
    if sudo_user:
        return f"sudo -u {shlex.quote(sudo_user)} -H bash -lc {shlex.quote(cmd)}"
    return f"sudo bash -lc {shlex.quote(cmd)}"

def _exec_line_fabric(c: Optional[Connection], line: str, sudo: bool, sudo_user: Optional[str], prefix: str):
    parts = shlex.split(line)
    if not parts: return 0

    def run(cmd: str, pty: bool = True):
        if c is None:
            full = cmd if not sudo else _sudo_wrap(cmd, sudo_user)
            print(f"{prefix}$ {full}")
            return _run_local(full)
        else:
            print(f"{prefix}$ {cmd if not sudo else '(sudo) ' + cmd}")
            if sudo:
                # Use sudo; if sudo_user provided, wrap with sudo -u
                if sudo_user:
                    cmd = f"sudo -u {shlex.quote(sudo_user)} -H bash -lc {shlex.quote(cmd)}"
                else:
                    cmd = f"sudo bash -lc {shlex.quote(cmd)}"
                r = c.run(cmd, pty=True, warn=True, hide=False)
            else:
                r = c.run(cmd, pty=True, warn=True, hide=False)
            return r.exited

    op = parts[0]
    args = parts[1:]

    if op == "shell":
        cmd = " ".join(args)
        if not cmd: raise ValueError("shell needs a command")
        return run(cmd)

    if op == "packages":
        if len(args) < 2: raise ValueError("packages install/remove <names...>")
        action, names = args[0], args[1:]
        if action == "install":
            return run(" ".join(["apt -y install"] + names))
        if action == "remove":
            return run(" ".join(["apt -y remove"] + names))
        raise ValueError(f"Unknown packages action: {action}")

    if op == "service":
        if len(args) < 2: raise ValueError("service <start|stop|enable|disable|restart> <name>")
        action, name = args[0], args[1]
        map_cmd = {
            "start":   f"systemctl start {shlex.quote(name)}",
            "stop":    f"systemctl stop {shlex.quote(name)}",
            "enable":  f"systemctl enable {shlex.quote(name)}",
            "disable": f"systemctl disable {shlex.quote(name)}",
            "restart": f"systemctl restart {shlex.quote(name)}",
        }
        if action not in map_cmd: raise ValueError(f"Unknown service action: {action}")
        return run(map_cmd[action])

    if op == "directory":
        pos, kv = _split_kv(args)
        if not pos: raise ValueError("directory <path> [mode=0755]")
        path = pos[0]; mode = kv.get("mode")
        rc = run(f"mkdir -p {shlex.quote(path)}")
        if rc == 0 and mode:
            rc = run(f"chmod {shlex.quote(mode)} {shlex.quote(path)}")
        return rc

    if op == "copy":
        pos, kv = _split_kv(args)
        if len(pos) < 2: raise ValueError("copy <local> <remote> [mode=0644] [user=...] [group=...]")
        local, remote = pos[0], pos[1]
        mode = kv.get("mode")
        owner = kv.get("user")
        group = kv.get("group")
        if c is None:
            # local copy
            import shutil
            os.makedirs(os.path.dirname(remote), exist_ok=True)
            shutil.copyfile(local, remote)
            if mode:
                run(f"chmod {shlex.quote(mode)} {shlex.quote(remote)}")
            if owner or group:
                og = f"{owner or ''}:{group or ''}"
                run(f"chown {og} {shlex.quote(remote)}")
            return 0
        else:
            c.put(local, remote=remote)
            if mode:
                run(f"chmod {shlex.quote(mode)} {shlex.quote(remote)}")
            if owner or group:
                og = f"{owner or ''}:{group or ''}"
                run(f"chown {og} {shlex.quote(remote)}")
            return 0

    if op == "describe":
        return 0

    raise ValueError(f"Unknown verb: {op}")

# ---------- Built-in tasks as tiny DSL blocks ----------
BUILTINS: Dict[str, List[str]] = {
    "update": ["shell sudo apt -y update"],
    "upgrade": ["shell sudo apt -y upgrade"],
    "reboot": ["shell sudo shutdown -r +1 'ff reboot requested'"],
    "docker_install": [
        "shell sudo apt -y update",
        "shell sudo apt -y install ca-certificates curl gnupg",
        "shell sudo install -m 0755 -d /etc/apt/keyrings",
        "shell curl -fsSL https://download.docker.com/linux/$(. /etc/os-release; echo $ID)/gpg | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg",
        "shell sudo chmod a+r /etc/apt/keyrings/docker.gpg",
        "shell bash -lc \"echo \\\"deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/$(. /etc/os-release; echo $ID) $(. /etc/os-release; echo $VERSION_CODENAME) stable\\\" | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null\"",
        "shell sudo apt -y update",
        "shell sudo apt -y install docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin",
        "shell sudo usermod -aG docker ${SUDO_USER:-$USER} || true",
    ],
    "nginx_install": [
        "packages install nginx",
        "service enable nginx",
        "service start nginx",
    ],
}

# ---------- CLI ----------
def _print_list():
    print("Built-ins:")
    print("  " + "  ".join(BUILTINS.keys()))
    dsl = list_dsl_tasks_with_desc()
    if dsl:
        resolved = _find_pfyfile()
        source = resolved if os.path.exists(resolved) else "embedded PFY_EMBED"
        print(f"From {source}:")
        for name, desc in dsl:
            if desc:
                print(f"  {name}  —  {desc}")
            else:
                print(f"  {name}")
    if ENV_MAP:
        print("Environments:")
        for k, v in ENV_MAP.items():
            vs = _normalize_hosts(v)
            print(f"  {k}: {', '.join(vs) if vs else '(empty)'}")

def main(argv: List[str]) -> int:
    env_names: List[str] = []
    host_specs: List[str] = []
    user = None
    port = None
    sudo = False
    sudo_user = None

    # Parse tokens until first non-option (task)
    tasks: List[str] = []
    i = 0
    while i < len(argv):
        a = argv[i]
        if "=" in a and not a.startswith("--"):
            k, v = a.split("=", 1)
            if k == "hosts": host_specs.extend(_normalize_hosts(v))
            elif k == "host": host_specs.append(v.strip())
            elif k == "env": env_names.append(v.strip())
            elif k == "user": user = v
            elif k == "port": port = v
            elif k in ("sudo", "become"): sudo = v.lower() in ("1","true","yes","on")
            elif k in ("sudo_user", "become_user"): sudo_user = v
            else:
                tasks = argv[i:]; break
            i += 1; continue
        if a == "--":
            tasks = argv[i+1:]; break
        tasks = argv[i:]; break

    if not tasks:
        print("Usage: ff [env=NAME]* [hosts=..|host=..]* [user=..] [port=..] [sudo=true] [sudo_user=..] <task|list> [more_tasks...]")
        print("\nAvailable tasks:"); _print_list(); return 0

    if tasks[0] == "list":
        _print_list(); return 0

    # Resolve hosts:
    env_hosts = _merge_env_hosts(env_names)
    merged_hosts = _dedupe_preserve_order(env_hosts + host_specs)
    if not merged_hosts:
        merged_hosts = ["@local"]

    # Load tasks
    dsl_src = _load_pfy_source_with_includes()
    dsl_tasks = parse_pfyfile_text(dsl_src)

    # Task order: can run multiple tasks in a single invocation
    selected = []
    for tname in tasks:
        if tname in BUILTINS:
            selected.append((tname, BUILTINS[tname]))
        elif tname in dsl_tasks:
            selected.append((tname, dsl_tasks[tname].lines))
        else:
            print(f"[error] no such task: {tname}", file=sys.stderr)
            return 1

    # Execute in parallel across hosts
    def run_host(hspec: str):
        spec = _parse_host(hspec, default_user=user, default_port=port)
        prefix = f"[{hspec}]"
        if spec.get("local"):
            ctuple = (None, sudo, sudo_user)
        else:
            ctuple = _c_for(spec, sudo, sudo_user)
        c, sflag, suser = ctuple if isinstance(ctuple, tuple) else (None, sudo, sudo_user)
        # Open connection lazily
        if c is not None:
            try:
                c.open()
            except Exception as e:
                print(f"{prefix} connect error: {e}", file=sys.stderr)
                return 1
        rc = 0
        for tname, lines in selected:
            print(f"{prefix} --> {tname}")
            for ln in lines:
                try:
                    rc = _exec_line_fabric(c, ln, sflag, suser, prefix)
                    if rc != 0:
                        print(f"{prefix} !! command failed (rc={rc}): {ln}", file=sys.stderr)
                        return rc
                except Exception as e:
                    print(f"{prefix} !! error: {e}", file=sys.stderr)
                    return 1
        if c is not None:
            c.close()
        return rc

    rc_total = 0
    with ThreadPoolExecutor(max_workers=min(32, len(merged_hosts))) as ex:
        futs = {ex.submit(run_host, h): h for h in merged_hosts}
        for fut in as_completed(futs):
            h = futs[fut]
            try:
                rc = fut.result()
            except Exception as e:
                print(f"[{h}] !! unhandled: {e}", file=sys.stderr)
                rc = 1
            rc_total = rc_total or rc

    return rc_total

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
