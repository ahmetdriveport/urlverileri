name: Main
on:
  workflow_dispatch:
  schedule: [{cron: "50 15 * * 1-5"}]
permissions: {contents: write, actions: read}

jobs:
  run-main-all:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: {python-version: "3.12", cache: "pip"}
      - run: python -m pip install --upgrade pip && pip install -r requirements.txt borsapy matplotlib Pillow

      - run: python main_indis.py && ls -lh main_indis_fiyat.xlsx
      - run: python indicate_indis.py && ls -lh indis_indicators.xlsx
      - run: python main_indis_profit.py && ls -lh indis_profit.xlsx 2>/dev/null || echo "indis_profit.xlsx yok"

      - uses: actions/upload-artifact@v4
        if: always()
        with: {name: main-indis-fiyat-results, path: main_indis_fiyat.xlsx, retention-days: 6, if-no-files-found: ignore}
      - uses: actions/upload-artifact@v4
        if: always()
        with: {name: indis-indicators-results, path: indis_indicators.xlsx, retention-days: 6, if-no-files-found: ignore}
      - uses: actions/upload-artifact@v4
        if: always()
        with: {name: main-indis-profit-results, path: indis_profit.xlsx, retention-days: 6, if-no-files-found: ignore}

      - run: |
          python main.py && ls -lh fiyat.xlsx
          python -c "import pandas as pd; xl=pd.ExcelFile('fiyat.xlsx'); print('fiyat.xlsx:', xl.sheet_names)" || true
      - run: |
          python indicate.py && ls -lh indicators.xlsx
          python -c "import pandas as pd; xl=pd.ExcelFile('indicators.xlsx'); print('indicators.xlsx:', xl.sheet_names); [print(k, len(pd.read_excel(xl,k,nrows=2).columns) if k in xl.sheet_names else 'YOK') for k in ('Hacim20','Hacim50')]" || true

      - uses: actions/github-script@v7
        with:
          github-token: ${{ secrets.GITHUB_TOKEN }}
          script: |
            const fs = require('fs'), path = require('path'), {execSync} = require('child_process');
            const {owner, repo} = context.repo;
            const runs = await github.rest.actions.listWorkflowRuns({owner, repo, workflow_id: 'sektorpazar.yml', status: 'completed', conclusion: 'success', per_page: 5});
            if (!runs.data.workflow_runs.length) throw new Error('Başarılı sektorpazar run yok.');
            const runId = runs.data.workflow_runs[0].id;
            const arts = await github.rest.actions.listWorkflowRunArtifacts({owner, repo, run_id: runId});
            const target = arts.data.artifacts.find(a => a.name === 'sektorpazar-excel');
            if (!target) throw new Error(`Run ${runId} sektorpazar-excel yok.`);
            const dl = await github.rest.actions.downloadArtifact({owner, repo, artifact_id: target.id, archive_format: 'zip'});
            const dir = 'sektorpazar_in', zip = path.join(dir, 'sektorpazar.zip');
            fs.mkdirSync(dir, {recursive: true});
            const res = await fetch(dl.url);
            if (!res.ok) throw new Error(`ZIP hatası: ${res.status}`);
            fs.writeFileSync(zip, Buffer.from(await res.arrayBuffer()));
            execSync(`unzip -o "${zip}" -d "${dir}"`, {stdio: 'inherit'});

      - run: python endeks_kiyas.py && ls -lh endeks_kiyas.xlsx
      - uses: actions/upload-artifact@v4
        if: always()
        with: {name: endeks-kiyas-results, path: endeks_kiyas.xlsx, retention-days: 6, if-no-files-found: ignore}

      - run: rm -rf endeks-charts && ls -lh main_indis_fiyat.xlsx indis_indicators.xlsx endeks_kiyas.xlsx && python -u png_indis.py && find endeks-charts -type f -name "*.png" | wc -l
      - run: |
          rm -rf /tmp/endeks-pub && mkdir -p /tmp/endeks-pub && [ -d endeks-charts ] || exit 1
          cp -a endeks-charts/. /tmp/endeks-pub/
          n=$(find /tmp/endeks-pub -type f -name "*.png" | wc -l); echo "endeks PNG: $n"; [ "$n" -eq 0 ] && exit 1
          cd /tmp/endeks-pub && git init -q && git checkout -b endeks-charts && git config user.name github-actions[bot] && git config user.email 41898282+github-actions[bot]@users.noreply.github.com
          git add -A && git commit -m "Update endeks PNG charts" && git push -f "https://x-access-token:${{ secrets.GITHUB_TOKEN }}@github.com/${{ github.repository }}.git" endeks-charts

      - run: python png.py && ls -la hisse-charts && find hisse-charts -type f -name "*.png" | wc -l
      - run: |
          rm -rf /tmp/hisse-pub && mkdir -p /tmp/hisse-pub && [ -d hisse-charts ] || exit 1
          cp -a hisse-charts/. /tmp/hisse-pub/
          n=$(find /tmp/hisse-pub -type f -name "*.png" | wc -l); echo "hisse PNG: $n"; [ "$n" -eq 0 ] && exit 1
          cd /tmp/hisse-pub && git init -q && git checkout -b hisse-charts && git config user.name github-actions[bot] && git config user.email 41898282+github-actions[bot]@users.noreply.github.com
          git add -A && git commit -m "Update PNG charts" && git push -f "https://x-access-token:${{ secrets.GITHUB_TOKEN }}@github.com/${{ github.repository }}.git" hisse-charts

      - run: python main_profit.py && ls -lh profit.xlsx 2>/dev/null || echo "profit.xlsx yok"

      - uses: actions/upload-artifact@v4
        if: always()
        with: {name: fiyat-results, path: fiyat.xlsx, retention-days: 6, if-no-files-found: ignore}
      - uses: actions/upload-artifact@v4
        if: always()
        with: {name: indicators-results, path: indicators.xlsx, retention-days: 6, if-no-files-found: ignore}
      - uses: actions/upload-artifact@v4
        if: always()
        with: {name: hisse-charts-results, path: hisse-charts, retention-days: 6, if-no-files-found: ignore}
      - uses: actions/upload-artifact@v4
        if: always()
        with: {name: profit-results, path: profit.xlsx, retention-days: 6, if-no-files-found: ignore}

      - run: curl -sfL -X POST -H "Accept: application/vnd.github+json" -H "Authorization: Bearer ${{ secrets.PRIVATE_REPO_TOKEN }}" https://api.github.com/repos/ahmt-ay/urlveri-drive/dispatches -d '{"event_type":"artifacts_ready"}'
