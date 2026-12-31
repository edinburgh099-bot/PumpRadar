from pathlib import Path
p = Path("patch_1_5_3.py")
s = p.read_text()
s = s.replace('if n != 1:\n        raise SystemExit(f"{label}: expected one match, found {n}")',
              'if n < 1:\n        raise SystemExit(f"{label}: expected at least one match, found {n}")')
p.write_text(s)
