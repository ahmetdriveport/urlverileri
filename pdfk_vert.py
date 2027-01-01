name: pdfk-all

on:
  workflow_dispatch:
    inputs:
      target_branch:
        description: "Push edilecek hedef branch adı"
        required: false
        default: "data"
        type: string

concurrency:
  group: pdfk-all-${{ github.ref }}
  cancel-in-progress: false

permissions:
  contents: write

jobs:
  run-scripts:
    runs-on: ubuntu-latest
    env:
      PDFK: ${{ secrets.PDFK }}
    steps:
      - name: Checkout repo
        uses: actions/checkout@v4

      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version: "3.12"
          cache: "pip"

      - name: Install dependencies
        run: |
          python -m pip install --upgrade pip
          pip install requests pandas numpy openpyxl pytz

      - name: Onceki pdfk_vert dosyasini hedef branchten al
        env:
          TARGET_BRANCH: ${{ inputs.target_branch || 'data' }}
        run: |
          set -euo pipefail
          mkdir -p prev_in
          git fetch origin "$TARGET_BRANCH" --depth=1 2>/dev/null || true
          if git show-ref --verify --quiet "refs/remotes/origin/$TARGET_BRANCH"; then
            git show "origin/$TARGET_BRANCH:pdfk_vert.xlsx" > prev_in/pdfk_vert.xlsx 2>/dev/null || rm -f prev_in/pdfk_vert.xlsx
          fi
          if [ -s prev_in/pdfk_vert.xlsx ]; then
            echo "Onceki pdfk_vert hazir: prev_in/pdfk_vert.xlsx"
          else
            echo "Onceki pdfk_vert bulunamadi, tam 500 gunluk cekim yapilacak."
          fi

      - name: Run vert script
        env:
          ONCEKI_PDFK_XLSX: prev_in/pdfk_vert.xlsx
        run: python pdfk_vert.py

      - name: Run horz script
        run: python pdfk_horz.py

      - name: Cikti artifact yukle
        uses: actions/upload-artifact@v4
        with:
          name: pdfk_ciktilari
          path: |
            pdfk_vert.xlsx
            pdfk_horz.xlsx
          retention-days: 6

      - name: Push Excel files to target branch
        env:
          TARGET_BRANCH: ${{ inputs.target_branch || 'data' }}
        run: |
          set -euo pipefail
          git config user.name "github-actions[bot]"
          git config user.email "41898282+github-actions[bot]@users.noreply.github.com"

          mkdir -p /tmp/pdfk-out
          cp pdfk_vert.xlsx pdfk_horz.xlsx /tmp/pdfk-out/

          git fetch origin "$TARGET_BRANCH" --depth=1 2>/dev/null || true
          if git show-ref --verify --quiet "refs/remotes/origin/$TARGET_BRANCH"; then
            git checkout -B "$TARGET_BRANCH" "origin/$TARGET_BRANCH"
          else
            git checkout --orphan "$TARGET_BRANCH"
            git rm -rf . 2>/dev/null || true
          fi

          cp /tmp/pdfk-out/pdfk_vert.xlsx /tmp/pdfk-out/pdfk_horz.xlsx .
          git add pdfk_vert.xlsx pdfk_horz.xlsx

          if git diff --cached --quiet; then
            echo "Degisiklik yok, commit atlandi."
          else
            git commit -m "chore: update PDFK Excel outputs ($(date -u +'%Y-%m-%d %H:%M UTC'))"
            git push -u origin "$TARGET_BRANCH"
          fi
