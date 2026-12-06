"""Draw docs/architecture.png from the Mermaid diagram in docs/architecture.md.

    python -m kestrel_m3.architecture

Needs mermaid-cli (`npm install -g @mermaid-js/mermaid-cli`, or MMDC=<path to mmdc>) and an
installed Chrome or Edge (CHROME_PATH=<path> if it is somewhere else), so mermaid-cli downloads no
browser of its own. Next to the picture it writes the SHA-256 of the diagram it was drawn from:
tests/test_architecture.py fails when the diagram changed and the picture was not redrawn.
"""
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

from . import config

DOC = config.M3_DIR / 'docs' / 'architecture.md'
PNG = config.M3_DIR / 'docs' / 'architecture.png'
STAMP = config.M3_DIR / 'docs' / 'architecture.png.sha256'
BROWSERS = [r'C:\Program Files\Google\Chrome\Application\chrome.exe',
            r'C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe',
            '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
            '/usr/bin/google-chrome', '/usr/bin/chromium']


def diagram():
    """The one Mermaid block of docs/architecture.md."""
    blocks = re.findall(r'```mermaid\n(.*?)```', DOC.read_text(encoding='utf-8'), re.S)
    assert len(blocks) == 1, f'{len(blocks)} mermaid blocks in docs/architecture.md'
    return blocks[0]


def digest():
    return hashlib.sha256(diagram().encode('utf-8')).hexdigest()


def render():
    chrome = os.environ.get('CHROME_PATH') or next((p for p in BROWSERS if Path(p).exists()), None)
    mmdc = os.environ.get('MMDC') or shutil.which('mmdc')
    if not chrome or not mmdc:
        raise SystemExit('needs mermaid-cli (npm install -g @mermaid-js/mermaid-cli, or MMDC=...) '
                         'and Chrome or Edge (CHROME_PATH=...)')
    with tempfile.TemporaryDirectory() as tmp:
        source, browser = Path(tmp) / 'architecture.mmd', Path(tmp) / 'puppeteer.json'
        source.write_text(diagram(), encoding='utf-8')
        browser.write_text(json.dumps({'executablePath': chrome}), encoding='utf-8')
        subprocess.run([mmdc, '-i', str(source), '-o', str(PNG), '-p', str(browser),
                        '-b', 'white', '-s', '2', '-w', '1800'], check=True, shell=os.name == 'nt')
    STAMP.write_text(digest() + '\n', encoding='utf-8')
    print(f'drew docs/architecture.png ({PNG.stat().st_size / 1e3:,.0f} kB) from the diagram {digest()[:12]}')


if __name__ == '__main__':
    render()
