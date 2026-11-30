"""Static checks for the notebooks: valid structure, parsable Python and no committed outputs."""
import ast
import json
import pathlib
import sys

NOTEBOOKS = pathlib.Path(__file__).resolve().parent.parent / "notebooks"


def problems_in(path):
    try:
        notebook = json.loads(path.read_text(encoding="utf-8"))
        cells = notebook["cells"]
    except (ValueError, KeyError) as error:
        return [f"not a valid notebook ({error})"]

    problems = []
    for number, cell in enumerate(cells, start=1):
        if cell["cell_type"] != "code":
            continue
        source = "".join(cell["source"])
        if cell.get("outputs"):
            problems.append(f"cell {number}: clear the output before committing")
        if source.lstrip().startswith("%"):
            continue  # Databricks magic command, not Python
        try:
            ast.parse(source)
        except SyntaxError as error:
            problems.append(f"cell {number}: syntax error on line {error.lineno}: {error.msg}")
    return problems


def main():
    paths = sorted(NOTEBOOKS.glob("*.ipynb"))
    if not paths:
        print(f"No notebooks found in {NOTEBOOKS}")
        return 1

    failed = False
    for path in paths:
        problems = problems_in(path)
        failed = failed or bool(problems)
        print(f"{'FAIL' if problems else 'PASS'}  {path.name}")
        for problem in problems:
            print(f"      {problem}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
