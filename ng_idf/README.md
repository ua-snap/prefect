# NG-IDF pipeline flow

Runs the NG-IDF curation pipeline ([ua-snap/ng-idf_curation](https://github.com/ua-snap/ng-idf_curation)) on Chinook and documents every stage as Prefect artifacts.

NG-IDF means next-generation intensity-duration-frequency curves. The model and the method are H. Yan's NG-IDF app (PNNL). We run it for about 560 Alaska places × 12 climate datasets.

The science and the checks live in the curation repo (`ngidf/pipeline.py`, `ngidf/qa/`). This flow only drives that code over SSH, the same way the other flows in this repo do.

## What a run does

1. Downloads fresh copies of the curation repo (`branch_name`, or an exact `curation_commit`) and of `ua-snap/rasdaman-audit` into a new folder for this flow run on Chinook: `<working_directory>/ngidf_flow_run_<time>_<run name>/`.
   - The SSH account owns the copies, so git needs no `safe.directory` settings, and any account in the data directory's group can run the flow.
   - Jobs still queued from an earlier flow run keep the code they were prepared with.
   - Folders with that prefix older than 30 days are deleted; nothing else in `working_directory` is touched.
2. Asks the pipeline for its plan. Each of the 25 stages has a **fingerprint**: a hash of its code, inputs and settings.
   - A stage whose fingerprint already has a passing result is **reused**, not run again.
   - A changed stage runs in a new directory. Nothing is overwritten.
3. Submits every stage that is ready. Independent stages, such as the 12 forcing datasets, run side by side on Slurm.
4. Waits for the jobs and runs the stage's checks (`finalize`), then repeats until nothing more can run.
5. Cuts a release when `release_name` is set and every stage passed.

## Artifacts

| Key | What it is |
|---|---|
| `ngidf-plan` | The model version (the author's commit and the SNAP mirror tag), the curation commit, and what will run or be reused |
| `ngidf-<stage>` | One per stage: <ul><li>the verdict</li><li>every check with its result</li><li>measurements</li><li>Slurm accounting</li><li>exactly what the fingerprint covers</li></ul> |
| `ngidf-<stage>-<table>` | Tables too large to inline, such as the forcing comparison with the author's files per cell |
| `ngidf-summary` | <ul><li>One verdict, with one row per stage</li><li>The warnings worth reading</li><li>Where the report is</li></ul> |

Reused stages get artifacts too, so every flow run is a complete record.

Status is always shown as an icon and a word: ✅ Passed, ⚠️ Passed with warnings, ❌ Failed.

The report for the dataset author is a separate self-contained HTML file written by the `qa` stage. The summary artifact gives its path.

## Parameters

| Parameter | Default | |
|---|---|---|
| `ssh_username`, `ssh_private_key_path` | `snapdata`, `/home/snapdata/.ssh/id_rsa` | Chinook account the flow logs in as (a member of the data directory's group) and its RSA key without a passphrase |
| `branch_name` | `main` | Branch of the **curation** repo (`ng-idf_curation`), not of this prefect repo |
| `working_directory` | `~/ngidf_flow_runs` | Where each flow run downloads the code on Chinook, in a new subfolder (`~` is the SSH account's home) |
| `model_version` | repo's `CURRENT` | Label of a file in `config/model_versions/` |
| `data_root` | `config/paths.env` | Override the data directory |
| `curation_commit` | branch head | Run an exact commit |
| `stop_before` | none | Stop before this stage and everything after it. Use `runs` to look at the reference runs before spending the ~6,700 production runs |
| `retry_failed` | `False` | Run failed stages again. The failed attempt is moved aside, not deleted |
| `release_name` | none | Cut a release when everything passed |
| `poll_seconds` | 120 | Slurm queue polling interval |
| `max_queue_failures` | 15 | Give up after this many failed Slurm queue checks in a row (30 min at the default interval). The jobs keep running; start the flow again with the same settings and it waits for them |
| `driver_python` | `$HOME/miniconda3/bin/python3` | Python 3.9 or later on Chinook. `pipeline.py` uses only the standard library; the stages build their own conda environments from lock files |

## A new model version

When the author updates the model (the soil-temperature DHSVM is expected by the end of 2026):

1. Mirror the commit into `ua-snap/NG_IDF` as tag `app-<sha7>`:
   ```bash
   git fetch https://github.com/hydro-yan/NG_IDF_AWS.git <commit>
   git tag -a app-<sha7> <commit> -m "..."
   git push https://github.com/ua-snap/NG_IDF.git refs/tags/app-<sha7>
   ```
2. Add `config/model_versions/<sha7>.env` to the curation repo, with `BASELINE_MODEL` set to the previous label. Commit it.
3. Run this flow with `model_version=<sha7>`, or update `CURRENT`.

The flow checks that the tag exists and resolves to the commit in the version file before it downloads anything.

Only the stages that read the model run again: app → DHSVM build → reference runs → production runs and land-cover scenario runs → coverage → QA. The forcing extraction (about 30 TB of reads) is reused.

The QA report then includes:
- a model-change section: what changed in the author's code, method settings and DHSVM source;
- a release comparison: how far the curves moved, by dataset, land cover and place.

## Requirements on Chinook

- The SSH account can read `ua-snap/NG_IDF`, which is private. The app stage clones it with `git`, so set up a credential helper or token for that account.
- Conda installed in `$HOME/miniconda3`, or set `driver_python`.
- Write access to the data directory in the curation repo's `config/paths.env`, or to `data_root`. The data directory is shared with the `snap` group, so any member can run the flow (for example `snapdata`).
- Don't switch accounts while a flow run still has jobs in the Slurm queue: the flow finds its jobs with `squeue -u <account>`.

## Serve with PM2 (as `snapdata` on chinook04)

PM2 keeps the flow served as `snapdata` on chinook04, the way SNAP's other flows run, so anyone can start a run from the Prefect web page. The settings are in `ng_idf/pm2.config.js`.

**Once, logged in as `snapdata` on chinook04:**
```bash
pm2 --version
conda create -y -n ngidf_prefect -c conda-forge python=3.11 prefect=2.14.13 paramiko "griffe<1.0" "pydantic<2.11"
git clone --branch ng-idf-pipeline https://github.com/ua-snap/prefect.git ~/prefect-ngidf
ssh -i ~/.ssh/id_rsa -o BatchMode=yes snapdata@chinook04.rcs.alaska.edu true && echo key ok
~/miniconda3/bin/python3 --version
sbatch --test-only --partition=t2small --qos=tier2 --wrap=true
pm2 start ~/prefect-ngidf/ng_idf/pm2.config.js
pm2 save
pm2 logs ngidf_pipeline --lines 20
```

What each part is for:
- **The environment** `ngidf_prefect` matches the server, which runs Prefect 2.14.13. The two pins are required, because newer `griffe` and `pydantic` break Prefect 2.14. It is its own environment, so the one the other flows use is untouched.
- **The clone** `~/prefect-ngidf` is on this flow's branch, apart from the clone the other flows serve from.
- **The `ssh` line** checks that the flow can log in to chinook04 as `snapdata` with `~/.ssh/id_rsa`. It should print `key ok`.
- **The two checks before `pm2 start`:** the Python that runs `pipeline.py` must be 3.9 or later, and `snapdata` must be able to submit to the pipeline's partition. `sbatch --test-only` submits nothing.
- **`pm2 save`** brings the process back after a reboot.
- **`pm2 logs`** should say that the flow `ng-idf-pipeline` is being served.

Only one process should serve the deployment. Stop any other serve process (for example in someone's tmux) first.

**Start a run:** on the Prefect web page, go to **Deployments → ng-idf-pipeline → Run → Custom run**. Name the run (the name goes on the PDF cover) and set `branch_name`. The other parameters default to `snapdata` and its key. From a shell with Prefect 2.14 instead:
```bash
prefect deployment run 'ng-idf-pipeline/ng-idf-pipeline' --param branch_name=main
```

**After this flow's code changes** (this branch of the prefect repo), as `snapdata`:
```bash
cd ~/prefect-ngidf
git pull
pm2 restart ngidf_pipeline
```
Restart only when no flow run is in progress. A restart stops a running flow; its Slurm jobs keep going, and a new run with the same parameters picks them up. Changes to the curation repo need no restart, because every flow run downloads fresh code.

**Check on it:** `pm2 list`, `pm2 logs ngidf_pipeline`. If runs stay "Late" or "Scheduled" on the web page, the process is down: `pm2 restart ngidf_pipeline`.

## Run by hand (development)

```bash
export PYTHONPATH=$PWD        # the repo root, for utils/
python ng_idf/ngidf_pipeline.py      # serves the deployment "ng-idf-pipeline"
```
Stop the PM2 process first (`pm2 stop ngidf_pipeline` as `snapdata`), or two processes serve the same deployment.

## Tests

`test_ngidf_artifacts.py` covers the artifact text and the decision of what to run. It needs no server or SSH:

```bash
python -m pytest ng_idf/test_ngidf_artifacts.py
```
