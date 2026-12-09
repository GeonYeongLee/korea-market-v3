# Ruff Gate Workflow (workspace-local, Python only)

이 워크스페이스(`korea-market_v4-anchor`)에서 시작하는 세션에서만 적용됩니다.
다른 워크스페이스/전역 설정에는 영향을 주지 않습니다.

## 턴 종료 전 필수 게이트

코드 수정(편집/생성)이 있었다면, 완료 보고 전에 반드시 아래를 실행하세요.
한 턴에 여러 파일을 고쳐도, 매 수정마다가 아니라 **턴 종료 시 1회**만 검사합니다.

1. 변경된 `.py` 파일만 수집합니다 (스테이징 + unstaged + untracked):

   ```powershell
   $files = @()
   $files += git diff --name-only HEAD -- '*.py'
   $files += git ls-files --others --exclude-standard -- '*.py'
   $files = $files | Sort-Object -Unique | Where-Object { $_ -and (Test-Path $_) }
   ```

2. 수집된 파일들에 대해서만 lint + format 검사를 실행합니다:

   ```powershell
   py -3.12 -m ruff check @files
   py -3.12 -m ruff format --check @files
   ```

3. 실패하면:
   - 같은 턴 안에서 원인을 수정합니다.
   - `py -3.12 -m ruff check @files --fix` 같은 자동수정은 허용합니다 (단, `--unsafe-fixes` 금지).
   - 수정 후 위 1~2를 다시 실행해 통과를 확인합니다.
   - 통과 전에는 완료 보고를 하지 않습니다.

4. 변경된 `.py`가 없으면 이 게이트는 건너뜁니다.

## 범위 제한

- 이 게이트는 Python 파일에만 적용합니다.
- `pyproject.toml`의 Ruff 설정(ratchet)을 따릅니다. 설정에 없는 규칙을 새로 만들지 않습니다.
- 이미 존재하는 위반(이번 턴에 건드리지 않은 파일)은 이 게이트의 범위 밖입니다.
- 삭제된 파일은 수집에서 제외합니다.
