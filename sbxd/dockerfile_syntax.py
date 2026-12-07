"""Dockerfile syntax shared by the image builder (sbxd/builder.py) and the gateway's Daytona layers
(gateway/daytona_compat.py), so both read a Dockerfile the same way. Python 3.9+, standard library only."""
import re


def parse_dockerfile(text):
    """-> list of (INSTR, rest). Joins continuations (dropping comment lines inside them, as Docker does), keeps
    heredoc bodies (RUN <<EOF ... EOF)."""
    lines, out, i = text.split("\n"), [], 0
    while i < len(lines):
        line = lines[i]
        i += 1
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        while line.rstrip().endswith("\\") and i < len(lines):
            nxt = lines[i]
            i += 1
            if nxt.lstrip().startswith("#"):
                continue
            line = line.rstrip()[:-1] + nxt  # Docker drops the backslash-newline pair
        m = re.search(r"<<-?\s*['\"]?(\w+)['\"]?", line)
        if m and line.split(None, 1)[0].upper() in ("RUN", "COPY"):
            term, body = m.group(1), []
            while i < len(lines) and lines[i].strip() != term:
                body.append(lines[i])
                i += 1
            i += 1
            line = line + "\n" + "\n".join(body) + "\n" + term
        instr, _, rest = line.strip().partition(" ")
        out.append((instr.upper(), rest.strip()))
    return out


def final_base(text):
    """The image the last FROM names (the final stage's base, flags such as --platform skipped), or None."""
    base = None
    for instr, rest in parse_dockerfile(text or ""):
        if instr == "FROM":
            words = [w for w in rest.split() if not w.startswith("--")]
            base = words[0] if words else None
    return base
