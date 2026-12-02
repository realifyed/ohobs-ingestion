# OHOBS Ingestion

Watch for named observation folders, run the [OHOBS Science Pipeline](https://github.com/realifyed/ohobs-science-pipeline), and browse the resulting calibrated FITS, quality checks, astrometry status, and provenance. The desktop app and CLI share a durable session queue.

## Start on this workstation

```powershell
python -m ohobs_ingest check
python -m ohobs_ingest gui
```

On Windows you can also open `ohobs-ingestion.pyw` with Python. In the desktop app, use **Settings** to select the inbox, results folder, and your OSP observatory YAML. Select **Start watching** for automatic processing or **Run folder** to submit a session immediately. Select a run and use **Open report** to see exposure outcomes and product links.

The `check` command reports the OSP executable, its installed version, the selected calibration strategy and the astrometry backend. After upgrading OSP, restart the watcher and run `check` to confirm it resolves the intended installation. Reprocess an existing session explicitly if you want fresh products from the new version.

The supplied `ingestion.json` uses `inbox/` and `results/`. The supplied `observatory.yaml` is a starting profile based on OSP's OHOBS-01 QHYminiCam8M example. Review the detector, FITS metadata, calibration, and astrometry settings for your instrument before processing observations. It uses an offline solver configuration and leaves unmeasured detector properties unset. OSP can publish calibrated products with a `PARTIAL` science outcome when later stages cannot complete.

For another machine, use Python 3.11 or newer. Install OSP as described in its [source installation guide](https://github.com/realifyed/ohobs-science-pipeline#install-from-source). Set `osp` to the full path to the installed OSP executable if the ingestion Python environment or `PATH` does not already contain it. The default setup can also find a sibling `ohobs-science-pipeline*` checkout with an installed `.venv`. The ingestion app uses only Python's standard library. On Linux, install your distribution's Tkinter package if you want the GUI. The CLI requires no display.

Run directly from this project or install the `ohobs-ingest` command with `python -m pip install .`. The command reads `ingestion.json` in the working directory by default. Use `--settings /path/to/ingestion.json` before the subcommand or set `OHOBS_INGEST_SETTINGS` when launching elsewhere.

For station-specific settings in a Git checkout, copy the templates to `ingestion.local.json` and `observatory.local.yaml`. Set `pipeline_config` in the local JSON to `observatory.local.yaml` and launch with `python -m ohobs_ingest --settings ingestion.local.json gui` or `watch`. Git ignores both local files, the default observation folders, and generated results.

## Deliver a session

```text
inbox/
  M42_2026-12-02/
    lights/
    darks/
    flats/
    flat_darks/
```

Each immediate subfolder of the inbox is a session. Its relative subdirectories can use any names. OSP identifies FITS frame types from their metadata and finds compatible calibration frames or masters. Use the session directory name as the label you want in the history. Use raw `.fits`, `.fit`, or `.fts` files. Shared raw calibration frames can live in a separate `calibration_dir` configured in your OSP YAML.

To build new masters, OSP needs a compatible stack for each required calibration role. The supplied profile uses a minimum of five frames per stack. For detector-aware CMOS processing in OSP 0.2.0, choose `calibration.flat_strategy` and any measured `detector_profiles` in your OSP YAML. Use `practical` only for approximate processing under the assumptions described by OSP. [OSP CMOS calibration guide](https://github.com/realifyed/ohobs-science-pipeline/blob/90df273a2b79e9ce48d1fd729a9c3cc6753b3b97/docs/user-guide/cmos-calibration.md)

- **Quiet mode** watches the session's FITS paths and file metadata. The default is a 60-second quiet period with scans every 5 seconds. Use a longer interval if transfers can pause, or use marker mode when the exporter knows exactly when delivery is complete.
- **Marker mode** waits for a file named `.ready` at the root of the session. Create it after copying and closing every FITS file. Remove it before adding to or replacing files in an existing session and recreate it when the update is finished.
- In either mode, a same-filesystem rename from a dot-prefixed staging directory to the final session name keeps the folder hidden from the watcher during transfer.

Keep the session available and unchanged throughout the run. Ingestion reads the source in place and preserves the raw files. A changed FITS delivery can queue a new run after it becomes ready. Changes only to the shared calibration library or solver environment can be picked up with **Reprocess folder** or `retry`. After editing the YAML or ingestion settings, restart the watcher to load them.

## CLI and unattended operation

```powershell
python -m ohobs_ingest watch
python -m ohobs_ingest run ".\inbox\M42_2026-12-02"
python -m ohobs_ingest run "D:\Observations\M42" --name "M42 follow-up" --queue-only
python -m ohobs_ingest list
python -m ohobs_ingest status RUN_ID
python -m ohobs_ingest retry RUN_ID
```

`watch` runs without a GUI. A normal `run` submits the folder and waits for the result. `--queue-only` returns immediately and leaves processing to a watcher or another waiting CLI run. A normal submission of the same delivery and profile returns its existing run. `retry` and `run --force` create a new revision and preserve previous reports. GUI and CLI processes using the same results directory share the journal and use one batch processor at a time.

On Windows, use Task Scheduler to make the watcher start unattended. Choose a startup trigger under the account that can access the inbox and OSP environment. Use the full path to `python.exe` as **Program/script**, the project directory as **Start in**, and these arguments with your actual settings path.

```text
-m ohobs_ingest --settings "C:\path\to\Ingestion\ingestion.json" watch
```

Enable restart after failure if desired and remove the task's execution time limit for continuous operation. Keep the results directory on a local disk for the shared SQLite journal and processor lock. If your input is on a Windows share, use a UNC path accessible to the account that runs the task. Ctrl+C in the CLI or **Stop watching** in the GUI stops new work after the current batch. After an interruption, restarting the watcher can resume the queued run using OSP's checkpoints.

## Results and exit codes

Every run has a directory under `results/sessions/`. Open `session.html` for the summary and links to the calibrated FITS and per-exposure quality, astrometry, and provenance. The directory also contains `result.json`, OSP's batch and integrity JSON when available, and the command logs inside `attempt-N/`. The FITS products and calibration masters live in the OSP YAML's `work_dir`, which defaults to `results/_osp` in the supplied profile.

The session summary displays the OSP version and exposure outcomes, including failures, quarantined inputs and any `UNVALIDATED` calibration flags. The CLI prints run data as JSON to stdout and progress to stderr. A completed CLI `run` or `retry` exits nonzero when OSP reports failed or quarantined exposures, product integrity fails, or ingestion cannot complete. OSP `PARTIAL` outcomes with integrity-verified FITS can return zero. Integrity verification checks the product files, and calibration validation describes the scientific evidence behind their calibration.

## Verification

```powershell
python -m unittest discover -s tests -v
```

To try a full reduction with the upstream [Core smoke fixture](https://github.com/realifyed/ohobs-science-pipeline/tree/main/examples), use its `synthetic_test: true` profile with a separate inbox, results directory, and OSP workspace. Put only the raw frame directories in the watched session. Keep the fixture's reference catalogue with the profile and the known-truth FITS outside the watched folder.
