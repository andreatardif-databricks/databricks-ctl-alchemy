#!/usr/bin/env python3
"""Auto-fix common ruff errors."""

import re
from pathlib import Path


def fix_file(filepath):
    """Fix common ruff errors in a file."""
    with open(filepath, 'r') as f:
        content = f.read()
    
    original = content
    
    # Fix type annotations: Dict -> dict, List -> list, Tuple -> tuple
    content = re.sub(r'\bDict\[', 'dict[', content)
    content = re.sub(r'\bList\[', 'list[', content)
    content = re.sub(r'\bTuple\[', 'tuple[', content)
    
    # Fix Optional[X] -> X | None
    content = re.sub(r'Optional\[([^\]]+)\]', r'\1 | None', content)
    
    # Fix open(..., 'r') -> open(...)
    content = re.sub(r'open\(([^)]+),\s*["\']r["\']\s*\)', r'open(\1)', content)
    
    # Remove trailing whitespace (W291)
    content = re.sub(r'[ \t]+$', '', content, flags=re.MULTILINE)
    
    # Remove whitespace from blank lines (W293)
    lines = content.split('\n')
    fixed_lines = []
    for line in lines:
        if line.strip() == '':
            fixed_lines.append('')
        else:
            fixed_lines.append(line)
    content = '\n'.join(fixed_lines)
    
    # Remove Dict, List, Tuple, Optional from typing imports
    def clean_typing_imports(match):
        imports_str = match.group(1)
        imports = [x.strip() for x in imports_str.split(',')]
        # Remove the deprecated ones
        imports = [imp for imp in imports if imp not in ('Dict', 'List', 'Tuple', 'Optional', 'dict', 'list', 'tuple')]
        if not imports:
            return ''  # Remove the entire import line
        imports.sort()
        return f'from typing import {", ".join(imports)}'
    
    content = re.sub(r'from typing import ([^\n]+)', clean_typing_imports, content)
    # Remove empty import lines
    content = re.sub(r'\nfrom typing import \n', '\n', content)
    
    if content != original:
        with open(filepath, 'w') as f:
            f.write(content)
        return True
    return False


def main():
    """Fix all Python files in src and tests."""
    paths = [
        Path('src/hermes/pipeline_framework'),
        Path('tests/unit'),
        Path('tests/conftest.py'),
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
    
    print(f"\nTotal files fixed: {fixed}")


if __name__ == '__main__':
    main()
