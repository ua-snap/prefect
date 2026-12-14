# NG-IDF pipeline flow

Runs the NG-IDF curation pipeline ([ua-snap/ng-idf_curation](https://github.com/ua-snap/ng-idf_curation)) on
Chinook and documents every stage as Prefect artifacts.

NG-IDF means next-generation intensity-duration-frequency curves: the water reaching the ground (rain plus
snowmelt) expected over 1 to 72 hours at return periods of 2 to 500 years. The model and the method are H. Yan's
NG-IDF app (PNNL). The pipeline runs it for the 565 Alaska places of the SNAP API × 12 climate datasets (about
7,000 model runs) and delivers Rasdaman coverages and a QC package.

The science, the stages and their checks live in the curation repo. Its
[README](https://github.com/ua-snap/ng-idf_curation#readme) is the place to start: the method, a flowchart of
the pipeline with its inputs and outputs, the coverages, and where things stand. This flow only drives that code
over SSH, the same way the other flows in this repo do.

## What a run does

1. Downloads fresh copies of the curation repo (`branch_name`, or an exact `curation_commit`) and of
   `ua-snap/rasdaman-audit` into a new folder for this flow run on Chinook:
   `<working_directory>/ngidf_flow_run_<time>_<run name>/`.
   - The SSH account owns the copies, so git needs no `safe.directory` settings, and any account in the data
     directory's group can run the flow.
   - Jobs still queued from an earlier flow run keep the code they were prepared with.
   - Folders with that prefix older than 30 days are deleted; nothing else in `working_directory` is touched.
2. Asks the pipeline for its plan. Each of the 37 stages has a **fingerprint**: a hash of its code, inputs and
   settings.
   - A stage whose fingerprint already has a passing result is **reused**, not run again.
   - A changed stage runs in a new directory. Nothing is overwritten.
3. Submits every stage that is ready. Independent stages, such as the 12 forcing datasets, run side by side on
   Slurm.
4. Waits for the jobs and runs the stage's checks (`finalize`), then repeats until nothing more can run.
5. Builds the **QC package** (`pipeline.py package`) in `<data root>/packages/<time>_<model>_<run name>/`:
   - `ngidf_qc_<model>_<time>.pdf` and `.html`: what the run is, what ran, every check, known issues, inputs,
     method and provenance. This is the document to share;
   - `rasdaman/`: the three coverage files, the inputs tables and the `wcst_import` recipes, ready to ingest.
6. Cuts a release when `release_name` is set and every stage passed (optional; none so far).

**How long it takes.** Unchanged stages are reused in seconds. A full rerun of the ~6,700 production runs takes
about an hour on 8 nodes when the queue is quiet. The land-cover scenario runs take about 20 minutes for the 5
test places; for all places (~60,000 runs) about 550 CPU-hours. The raw forcing extraction (`extract_<dataset>`)
reads about 30 TB and is almost never rerun; converting it to station files (`forcing_<dataset>`) takes minutes to a
few hours per dataset.

## Artifacts

| Key | What it is |
|---|---|
| `ngidf-plan` | The model version (the author's commit and the SNAP mirror tag), the curation commit, and what will run or be reused |
| `ngidf-<stage>` | One per stage: <ul><li>the verdict</li><li>every check with its result</li><li>measurements</li><li>Slurm accounting</li><li>exactly what the fingerprint covers</li></ul> |
| `ngidf-<stage>-<table>` | Tables too large to inline, such as the forcing comparison with the author's files per cell |
| `ngidf-summary` | <ul><li>One verdict, with one row per stage</li><li>The warnings worth reading</li><li>The path of the QC package</li></ul> |

Reused stages get artifacts too, so every flow run is a complete record.

Status is always shown as an icon and a word: ✅ Passed, ⚠️ Passed with warnings, ❌ Failed.

The `qa` stage also writes a self-contained HTML report (`stages/qa/<fingerprint>/out/report.html`); the QC
package includes its results.

## Parameters

| Parameter | Default | |
|---|---|---|
| `ssh_username`, `ssh_private_key_path` | `jdpaul3`, `/home/jdpaul3/.ssh/id_rsa_new` | Chinook account the flow logs in as (a member of the data directory's group) and its RSA key without a passphrase, listed in that account's `~/.ssh/authorized_keys` |
| `branch_name` | `main` | Branch of the **curation** repo (`ng-idf_curation`), not of this prefect repo |
| `working_directory` | `~/ngidf_flow_runs` | Where each flow run downloads the code on Chinook, in a new subfolder (`~` is the SSH account's home) |
| `model_version` | repo's `CURRENT` | Label of a file in `config/model_versions/` |
| `data_root` | `config/paths.env` | Override the data directory |
| `curation_commit` | branch head | Run an exact commit |
| `stop_before` | none | Stop before this stage and everything after it. Use `runs` to look at the reference runs before spending the ~6,700 production runs |
| `retry_failed` | `False` | Run failed stages again. The failed attempt is moved aside, not deleted |
| `release_name` | none | Cut a release when everything passed. Optional: no releases have been cut so far; the packages are the record |
| `poll_seconds` | 120 | Slurm queue polling interval |
| `max_queue_failures` | 15 | Give up after this many failed Slurm queue checks in a row (30 min at the default interval). The jobs keep running; start the flow again with the same settings and it waits for them |
| `driver_python` | `$HOME/miniconda3/bin/python3` | Python 3.9 or later on Chinook. `pipeline.py` uses only the standard library; the stages build their own conda environments from lock files |

## Serve from tmux (as `jdpaul3` on chinook04)

The Prefect server (`https://prefect.earthmaps.io`) only records deployments, runs and artifacts. The flow
itself runs inside the process that serves it, so that process must be up whenever you want to start a run. It
runs in a tmux session on chinook04, so it keeps going after you log out.

**Once:**

1. An SSH key the flow can use. The flow logs in to chinook04 over SSH, even though it already runs there. It
   needs an RSA private key without a passphrase whose public key is in the account's `~/.ssh/authorized_keys`.
   For `jdpaul3` that is `~/.ssh/id_rsa_new` (the default); `~/.ssh/id_rsa` on that account is **not** authorized.
2. An environment matching the server, which runs Prefect 2.14.13 (the two pins are required: newer `griffe` and
   `pydantic` break Prefect 2.14), a clone of this branch, and the server's address:
   ```bash
   conda create -y -n prefect2 -c conda-forge python=3.11 prefect=2.14.13 paramiko "griffe<1.0" "pydantic<2.11"
   git clone --branch ng-idf-pipeline https://github.com/ua-snap/prefect.git ~/prefect
   conda activate prefect2
   prefect config set PREFECT_API_URL=https://prefect.earthmaps.io/api
   ```

**If you are not `jdpaul3`:** the data directory belongs to `jdpaul3` and is shared with the `snap` group, so
any member can serve and run the flow with the setup above. Set `ssh_username` and `ssh_private_key_path` to
yours when you start a run.

**Start serving:**
```bash
ssh jdpaul3@chinook04.rcs.alaska.edu
tmux new -s ngidf
conda activate prefect2
cd ~/prefect
git pull
export PYTHONPATH=$PWD
python ng_idf/ngidf_pipeline.py
```
When it says the flow `ng-idf-pipeline` is being served, detach with Ctrl-b, then d, and log out. To come back,
log in to chinook04 by name (the tmux session exists only there) and run `tmux attach -t ngidf`. Ctrl-c stops
serving. Only one process may serve the deployment at a time.

**Start a run:** on the Prefect web page, go to **Deployments → ng-idf-pipeline → Run → Custom run**. Name the
run (the name goes on the PDF cover and into the package folder name) and set `branch_name`. The SSH account and
key default to `jdpaul3` and that account's `~/.ssh/id_rsa_new`. From a second tmux window (Ctrl-b, then c)
instead:
```bash
conda activate prefect2
prefect deployment run 'ng-idf-pipeline/ng-idf-pipeline' --param branch_name=main
```

**After this flow's code changes** (this branch of the prefect repo): in the tmux session, Ctrl-c, then
`git pull` and `python ng_idf/ngidf_pipeline.py` again. Do this only when no flow run is in progress. Stopping
the serve process stops a running flow; its Slurm jobs keep going, and a new run with the same parameters picks
them up. Changes to the curation repo need no restart, because every flow run downloads fresh code.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Runs stay "Late" or "Scheduled" on the web page | Nothing is serving the flow (the tmux session or its process is gone, for example after a login-node reboot) | Start serving again, as above |
| `ModuleNotFoundError: No module named 'utils'` | `PYTHONPATH` set on its own line without `export` | `export PYTHONPATH=$HOME/prefect` before `python` |
| `422 Unprocessable Entity ... 'labels' ... extra fields not permitted` | Prefect 3 client talking to the Prefect 2.14 server | Use the `prefect2` environment (Prefect 2.14.13) |
| `No module named 'griffe.dataclasses'` | `griffe` 1.0 or later with Prefect 2.14 | Install `"griffe<1.0"` and `"pydantic<2.11"` |
| A run stops making progress after the laptop sleeps | The flow was served from a laptop | Serve it from tmux on chinook04, as above |
| Flow run failed with "Gave up after 15 failed Slurm queue checks in a row" | Slurm's controller or the SSH connection stopped answering for about 30 minutes | The jobs were not cancelled. Start a new run with the same parameters: it waits for the jobs already submitted and reuses everything finished |
| A stage's Slurm jobs finished but the flow never moved on | The flow lost its connection and kept waiting | Cancel the flow run and start a new one with the same parameters. Nothing is lost |
| A stage fails its checks | See the stage's artifact (`ngidf-<stage>`) and its `logs/` | Fix the cause, then run again with `retry_failed` |

## A new model version

When the author updates the model (the soil-temperature DHSVM is expected by the end of 2026), mirror the commit
into `ua-snap/NG_IDF` as tag `app-<sha7>`:
```bash
git fetch https://github.com/hydro-yan/NG_IDF_AWS.git <commit>
git tag -a app-<sha7> <commit> -m "..."
git push https://github.com/ua-snap/NG_IDF.git refs/tags/app-<sha7>
```
then follow the curation README, section "A new model version" (add `config/model_versions/<sha7>.env` with
`BASELINE_MODEL` set to the previous label, commit it, and run this flow with `model_version=<sha7>` or update
`CURRENT`). The flow checks that the tag exists and resolves to the commit in the version file before it
downloads anything.

Only the stages that read the model run again: app → DHSVM build → reference runs → production runs and
land-cover scenario runs → coverage → QA. The forcing extraction (about 30 TB of reads) is reused. The QC package
then includes what changed in the author's code and how far the curves moved from the baseline release.

## Requirements on Chinook

- The SSH account can read `ua-snap/NG_IDF`, which is private, if the app stage reruns (a new model version). The
  app stage clones it with `git`, so set up a credential helper or token for that account.
- Conda installed in `$HOME/miniconda3`, or set `driver_python`.
- Write access to the data directory in the curation repo's `config/paths.env`, or to `data_root`. The data
  directory belongs to `jdpaul3` and is shared with the `snap` group, so any member can run the flow.
- Don't switch accounts while a flow run still has jobs in the Slurm queue: the flow finds its jobs with
  `squeue -u <account>`.

## Tests

`test_ngidf_artifacts.py` covers the artifact text and the decision of what to run. It needs no server or SSH:

```bash
python -m pytest ng_idf/test_ngidf_artifacts.py
```
