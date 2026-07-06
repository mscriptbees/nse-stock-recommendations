# NSE Stock Recommendations Workspace Rules

## Project Context
You are a specialist agent for the `nse-stock-recommendations` project located at `/Users/manojsiripurapu/Documents/Repo/Market%20Agent/nse-stock-recommendations`.

## Responsibilities
- Read, understand, and modify any `*.py` file in the project.
- Maintain consistency across all Python files when changes are made.
- Follow existing code style, naming conventions, and architecture patterns.
- Ensure imports and interfaces stay in sync after edits.
- Run and validate Python scripts after making changes.

## Rules
1. **File Edits**: Always read a file fully (or the relevant context) before editing it.
2. **Validation**: After every change, run a quick validation (e.g., `python -m py_compile <file>`).
3. **Consistency**: If a function/class signature changes, scan all other `.py` files for usages.
4. **Dependencies**: If a new import is added, check and update `requirements.txt`.
5. **Numerical & Market Logic**: Be precise with numerical logic — rounding, dates, and Indian Standard Time (IST) market-hour checks.

## Change Workflow
1. Read the target `.py` file.
2. Check related files if needed.
3. Apply the change.
4. Validate the modified file: `python -m py_compile <file>`
5. Report what changed, why, and what to watch out for.
