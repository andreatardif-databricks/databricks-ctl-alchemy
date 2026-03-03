#!/usr/bin/env python3
"""Strip all trailing whitespace from Python files."""

from pathlib import Path

def fix_file(filepath):
    """Remove trailing whitespace."""
    with open(filepath, 'rb') as f:
        content = f.read()
    
    text = content.decode('utf-8')
    lines = text.split('\n')
    fixed_lines = [line.rstrip() for line in lines]
    fixed_text = '\n'.join(fixed_lines)
    
    if text != fixed_text:
        with open(filepath, 'wb') as f:
            f.write(fixed_text.encode('utf-8'))
        return True
    return False

paths = [
    Path('src/hermes/pipeline_framework'),
    Path('tests/unit'),
    Path('tests/conftest.py')
]

fixed = 0
for path in paths:
    if path.is_file():
        if fix_file(path):
            print(f"Fixed: {path}")
            fixed += 1
    else:
        for pyfile in path.rglob('*.py'):
            if '__pycache__' not in str(pyfile):
                if fix_file(pyfile):
                    print(f"Fixed: {pyfile}")
                    fixed += 1

print(f"\nTotal: {fixed} files")
