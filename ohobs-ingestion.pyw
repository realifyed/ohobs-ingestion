"""Double-click to open the OHOBS Ingestion desktop application on Windows."""

from pathlib import Path
from tkinter import messagebox

from ohobs_ingest.gui import launch
from ohobs_ingest.settings import Settings


if __name__ == "__main__":
    try:
        launch(Settings.load(Path(__file__).with_name("ingestion.json")))
    except (OSError, ValueError) as exc:
        messagebox.showerror("OHOBS Ingestion", str(exc))
