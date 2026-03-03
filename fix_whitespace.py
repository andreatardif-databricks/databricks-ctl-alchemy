#!/usr/bin/env python3
"""Remove all trailing whitespace and whitespace on blank lines."""

from pathlib import Path


def fix_whitespace(filepath):
    """Remove trailing whitespace from all lines."""
    with open(filepath, 'r') as f:
        lines = f.readlines()
    
    fixed_lines = []
    changed = False
    
    for line in lines:
        # Remove all trailing whitespace including from blank lines
        stripped = line.rstrip()
        if stripped != line.rstrip('\n'):
            changed = True
        fixed_lines.append(stripped + '\n' if stripped or line.endswith('\n') else '')
    
    # Handle last line if it doesn't end with newline
    if fixed_lines and not fixed_lines[-1].endswith('\n'):
        fixed_lines[-1] = fixed_lines[-1] + '\n'
    
    if changed:
        with open(filepath, 'w') as f:
            f.writelines(fixed_lines)
        return True
    return False


def main():
    """Fix all Python files."""
    paths = [
        Path('src/hermes/pipeline_framework'),
        Path('tests/unit'),
        Path('tests/conftest.py'),
    ]
    
    fixed = 0
    for path in paths:
        if path.is_file():
            if fix_whitespace(path):
                print(f"Fixed: {path}")
                fixed += 1
        else:
            for pyfile in path.rglob('*.py'):
                if '__pycache__' not in str(pyfile):
                    if fix_whitespace(pyfile):
                        print(f"Fixed: {pyfile}")
                        fixed += 1
    
    print(f"\nTotal files fixed: {fixed}")


if __name__ == '__main__':
    main()
