"""Desktop controls for the same queue and pipeline used by the CLI."""

import os
import queue
import sqlite3
import subprocess
import sys
import tkinter as tk
import webbrowser
from datetime import datetime
from pathlib import Path
from threading import Event, Thread
from tkinter import filedialog, messagebox, ttk

from .engine import ACTIVE, Engine, Journal
from .settings import Settings

NAVY = "#142733"
PAPER = "#edf2f5"
WHITE = "#ffffff"
TEXT = "#192e3a"
MUTED = "#516978"
TEAL = "#006b62"


class App:
    def __init__(self, root: tk.Tk, settings: Settings):
        self.root = root
        self.settings = settings
        self.journal = Journal(settings.results)
        self.events = queue.Queue()
        self.tasks = {}
        self.closing = False
        self.runs = {}
        self.visible_runs = None
        self.values = {}
        self.style()
        self.build()
        self.root.protocol("WM_DELETE_WINDOW", self.close)
        self.refresh()
        self.root.after(300, self.poll)

    def style(self):
        self.root.title("OHOBS Ingestion")
        self.root.geometry("1170x770")
        self.root.minsize(895, 655)
        self.root.configure(background=PAPER)
        family = "Segoe UI" if os.name == "nt" else "TkDefaultFont"
        self.root.option_add("*Font", (family, 10))
        style = ttk.Style(self.root)
        style.theme_use("clam")
        style.configure(".", font=(family, 10), background=PAPER, foreground=TEXT)
        style.configure("TButton", padding=(12, 7), background=WHITE, foreground=TEXT)
        style.map("TButton", background=[("active", "#dce9ee")], foreground=[("disabled", "#6a808d")])
        style.configure("Primary.TButton", background=TEAL, foreground=WHITE)
        style.map(
            "Primary.TButton", background=[("active", "#00554b")], foreground=[("disabled", "#d8e4e3")]
        )
        style.configure("Treeview", background=WHITE, fieldbackground=WHITE, rowheight=31, borderwidth=0)
        style.configure("Treeview.Heading", background="#e6eef1", foreground=TEXT, padding=(9, 7))
        style.map("Treeview", background=[("selected", "#d1edeb")], foreground=[("selected", NAVY)])
        self.family = family

    def label(
        self, parent, text="", *, variable=None, bg=PAPER, fg=TEXT, size=10, weight="normal", **options
    ):
        return tk.Label(
            parent,
            text=text,
            textvariable=variable,
            bg=bg,
            fg=fg,
            font=(self.family, size, weight),
            anchor="w",
            **options,
        )

    def build(self):
        header = tk.Frame(self.root, bg=NAVY, padx=25, pady=17)
        header.pack(fill="x")
        self.label(header, "OHOBS Ingestion", bg=NAVY, fg=WHITE, size=22, weight="bold").pack(anchor="w")
        self.label(header, "Observation sessions", bg=NAVY, fg="#accbd0", size=10).pack(
            anchor="w", pady=(2, 0)
        )
        self.watch_state = tk.StringVar(value="Watcher idle")
        self.label(
            header,
            variable=self.watch_state,
            bg="#234552",
            fg=WHITE,
            padx=12,
            pady=6,
            weight="bold",
        ).place(relx=1, rely=0.5, anchor="e")

        body = tk.Frame(self.root, bg=PAPER, padx=24, pady=15)
        body.pack(fill="both", expand=True)
        toolbar = tk.Frame(body, bg=PAPER)
        toolbar.pack(fill="x")
        self.watch_button = ttk.Button(
            toolbar, text="Start watching", style="Primary.TButton", command=self.toggle_watch
        )
        self.watch_button.pack(side="left", padx=(0, 8))
        self.run_button = ttk.Button(toolbar, text="Run folder…", command=self.run_folder)
        self.run_button.pack(side="left", padx=(0, 8))
        ttk.Button(toolbar, text="Open inbox", command=self.open_inbox).pack(side="left")
        self.settings_button = ttk.Button(toolbar, text="Settings…", command=self.configure)
        self.settings_button.pack(side="right")
        self.inbox_line = tk.StringVar()
        self.update_inbox()
        self.label(body, variable=self.inbox_line, fg=MUTED).pack(fill="x", pady=(8, 12))

        cards = tk.Frame(body, bg=PAPER)
        cards.pack(fill="x", pady=(0, 14))
        for index, (key, title, color) in enumerate(
            (
                ("queued", "Queued", TEXT),
                ("running", "Running", TEAL),
                ("complete", "Complete", "#196046"),
                ("review", "Needs review", "#844b12"),
            )
        ):
            cards.columnconfigure(index, weight=1, uniform="card")
            card = tk.Frame(
                cards, bg=WHITE, padx=13, pady=7, highlightthickness=1, highlightbackground="#dce5e9"
            )
            card.grid(row=0, column=index, sticky="ew", padx=(0, 8) if index < 3 else (0, 0))
            self.values[key] = tk.StringVar(value="0")
            self.label(card, title, bg=WHITE, fg=MUTED, size=9).pack(fill="x")
            self.label(
                card,
                variable=self.values[key],
                bg=WHITE,
                fg=color,
                size=18,
                weight="bold",
            ).pack(fill="x")

        content = tk.Frame(body, bg=PAPER)
        content.pack(fill="both", expand=True)
        content.columnconfigure(0, weight=1, minsize=480)
        content.columnconfigure(1, weight=0, minsize=330)
        content.rowconfigure(1, weight=1)
        self.label(content, "Recent runs", size=12, weight="bold").grid(
            row=0, column=0, sticky="ew", pady=(0, 6)
        )
        self.label(content, "Run details", size=12, weight="bold").grid(
            row=0,
            column=1,
            sticky="ew",
            padx=(14, 0),
            pady=(0, 6),
        )
        list_frame = tk.Frame(content, bg=WHITE, highlightthickness=1, highlightbackground="#dce5e9")
        list_frame.grid(row=1, column=0, sticky="nsew")
        self.table = ttk.Treeview(
            list_frame,
            show="headings",
            columns=("name", "state", "fits", "queued"),
            selectmode="browse",
        )
        for column, heading, width in (
            ("name", "Session", 185),
            ("state", "Status", 105),
            ("fits", "FITS", 52),
            ("queued", "Queued", 115),
        ):
            self.table.heading(column, text=heading, anchor="w")
            self.table.column(
                column, width=width, minwidth=width - 15, stretch=column == "name", anchor="w"
            )
        scrollbar = ttk.Scrollbar(list_frame, orient="vertical", command=self.table.yview)
        self.table.configure(yscrollcommand=scrollbar.set)
        scrollbar.pack(side="right", fill="y")
        self.table.pack(side="left", fill="both", expand=True)
        self.table.bind("<<TreeviewSelect>>", self.update_details)
        self.table.bind("<Double-1>", self.open_report)
        self.table.bind("<Return>", self.open_report)
        for key, color in (
            ("complete", "#196046"),
            ("partial", "#804709"),
            ("failed", "#a53237"),
            ("superseded", "#7f4b2b"),
            ("running", TEAL),
        ):
            self.table.tag_configure(key, foreground=color)

        panel = tk.Frame(
            content, bg=WHITE, padx=13, pady=11, highlightthickness=1, highlightbackground="#dce5e9"
        )
        panel.grid(row=1, column=1, sticky="nsew", padx=(14, 0))
        self.detail_name = tk.StringVar()
        self.detail_text = tk.StringVar()
        self.label(
            panel,
            variable=self.detail_name,
            bg=WHITE,
            size=13,
            weight="bold",
            wraplength=285,
            justify="left",
        ).pack(fill="x")
        self.label(
            panel,
            variable=self.detail_text,
            bg=WHITE,
            fg=MUTED,
            wraplength=285,
            justify="left",
        ).pack(fill="x", pady=(5, 8))
        detail_actions = tk.Frame(panel, bg=WHITE)
        detail_actions.pack(side="bottom", fill="x")
        self.report_button = ttk.Button(detail_actions, text="Open report", command=self.open_report)
        self.report_button.grid(row=0, column=0, sticky="w", padx=(0, 7))
        self.results_button = ttk.Button(detail_actions, text="Open results", command=self.open_results)
        self.results_button.grid(row=0, column=1, sticky="w")
        self.retry_button = ttk.Button(detail_actions, text="Reprocess folder", command=self.retry)
        self.retry_button.grid(row=1, column=0, sticky="w", pady=(6, 0), columnspan=2)

        self.label(body, "Activity", size=11, weight="bold").pack(fill="x", pady=(11, 4))
        self.activity = tk.Text(
            body,
            height=4,
            bg=NAVY,
            fg="#e1edf1",
            wrap="word",
            padx=9,
            pady=5,
            bd=0,
            relief="flat",
            font=(self.family, 9),
            state="disabled",
            highlightthickness=0,
        )
        self.activity.pack(fill="x")
        self.append("Ready. Start watching the inbox or select a folder to run.")
        self.update_details()

    def append(self, message):
        self.activity.configure(state="normal")
        self.activity.insert("end", message + "\n")
        if int(self.activity.index("end-1c").split(".")[0]) > 250:
            self.activity.delete("1.0", "40.0")
        self.activity.see("end")
        self.activity.configure(state="disabled")

    def update_inbox(self):
        mode = (
            "Requires .ready"
            if self.settings.readiness == "marker"
            else f"{self.settings.quiet_seconds}s quiet period"
        )
        self.inbox_line.set(f"{self.settings.inbox}  ·  {mode}")

    def selected(self):
        selection = self.table.selection()
        return self.runs.get(selection[0]) if selection else None

    def refresh(self):
        runs = self.journal.list(250)
        if runs == self.visible_runs:
            return
        self.visible_runs = runs
        self.runs = {run["id"]: run for run in runs}
        ids = list(self.runs)
        for identifier in set(self.table.get_children()) - self.runs.keys():
            self.table.delete(identifier)
        for index, run in enumerate(runs):
            identifier = run["id"]
            queued = datetime.fromisoformat(run["queued_at"]).astimezone().strftime("%d %b %H:%M")
            values = (run["name"], run["status"].title(), run.get("products", "—"), queued)
            if self.table.exists(identifier):
                self.table.item(identifier, values=values, tags=(run["status"],))
                self.table.move(identifier, "", index)
            else:
                self.table.insert("", index, iid=identifier, values=values, tags=(run["status"],))
        if ids and not self.table.selection():
            self.table.selection_set(ids[0])
        for key, variable in self.values.items():
            states = {"partial", "failed", "superseded"} if key == "review" else {key}
            variable.set(str(sum(run["status"] in states for run in runs)))
        self.update_details()

    def update_details(self, _event=None):
        run = self.selected()
        if run:
            self.detail_name.set(run["name"])
            counts = "  ·  ".join(
                f"{state} {count}" for state, count in sorted(run.get("counts", {}).items())
            )
            message = run.get("message", "")
            if len(message) > 290:
                message = message[:290].rstrip() + "…"
            details = [
                run["status"].title() + ("  ·  " + counts if counts else ""),
                message,
                f"OSP {run['osp_version']}" if run.get("osp_version") else "",
                run["source"],
            ]
            self.detail_text.set("\n\n".join(detail for detail in details if detail))
            output = Path(run["output"])
            self.report_button.configure(
                state="normal" if (output / "session.html").is_file() else "disabled"
            )
            self.results_button.configure(state="normal" if output.is_dir() else "disabled")
        else:
            self.detail_name.set("No run selected")
            self.detail_text.set("Submitted and completed sessions appear in Recent runs.")
            self.report_button.configure(state="disabled")
            self.results_button.configure(state="disabled")
        can_retry = (
            run and run["status"] not in ACTIVE and "manual" not in self.tasks and not self.closing
        )
        self.retry_button.configure(state="normal" if can_retry else "disabled")

    def poll(self):
        while True:
            try:
                action, role, message = self.events.get_nowait()
            except queue.Empty:
                break
            if action in {"log", "error"}:
                self.append(message)
            if action == "error" and not self.closing:
                messagebox.showerror("OHOBS Ingestion", message, parent=self.root)
            if action == "done":
                self.tasks.pop(role, None)
                self.update_controls()
        if self.closing and not self.tasks:
            self.root.destroy()
            return
        try:
            self.refresh()
        except sqlite3.Error as exc:
            self.append(f"Could not refresh queue: {exc}")
        self.root.after(450, self.poll)

    def start_task(self, role, operation):
        settings = self.settings
        stop = Event()
        self.tasks[role] = stop
        self.update_controls()

        def emit(text):
            self.events.put(("log", role, text))

        def task():
            try:
                operation(Engine(settings), stop, emit)
            except (ValueError, OSError, sqlite3.Error, subprocess.TimeoutExpired) as exc:
                self.events.put(("error", role, str(exc)))
            finally:
                self.events.put(("done", role, ""))

        Thread(target=task, name=f"ohobs-{role}", daemon=True).start()

    def update_controls(self):
        if watch := self.tasks.get("watch"):
            self.watch_state.set("Watcher stopping" if watch.is_set() else "Watcher active")
            self.watch_button.configure(
                text="Stop watching", state="disabled" if watch.is_set() else "normal"
            )
        else:
            self.watch_state.set("Watcher idle")
            self.watch_button.configure(
                text="Start watching", state="disabled" if self.closing else "normal"
            )
        self.settings_button.configure(state="disabled" if self.tasks or self.closing else "normal")
        self.run_button.configure(
            state="disabled" if "manual" in self.tasks or self.closing else "normal"
        )
        self.update_details()

    def toggle_watch(self):
        if stop := self.tasks.get("watch"):
            stop.set()
            self.append("Stopping after any active session finishes.")
            self.update_controls()
        else:
            self.start_task("watch", lambda engine, stop, emit: engine.watch(stop, emit))

    def run_folder(self):
        path = filedialog.askdirectory(
            parent=self.root,
            title="Select a FITS session directory",
            initialdir=self.settings.inbox
            if self.settings.inbox.is_dir()
            else self.settings.file.parent,
        )
        if path:
            self.submit(Path(path))

    def submit(self, path, name=None, force=False):
        def operation(engine, stop, emit):
            identifier, created = engine.submit(path, name=name, force=force)
            emit(
                f"{'Queued' if created else 'Found existing run for'} {name or path.name} ({identifier[:8]})"
            )
            engine.wait_for(identifier, stop, emit)

        self.start_task("manual", operation)

    def retry(self):
        if run := self.selected():
            self.submit(Path(run["source"]), name=run["name"], force=True)

    def open_report(self, event=None):
        if event and getattr(event, "keysym", "") != "Return" and not self.table.identify_row(event.y):
            return
        if run := self.selected():
            report = Path(run["output"]) / "session.html"
            if report.is_file():
                self.open_path(report)

    def open_results(self):
        if run := self.selected():
            self.open_path(Path(run["output"]))

    def open_inbox(self):
        try:
            self.settings.inbox.mkdir(parents=True, exist_ok=True)
            self.open_path(self.settings.inbox)
        except OSError as exc:
            messagebox.showerror("OHOBS Ingestion", str(exc), parent=self.root)

    def open_path(self, path: Path):
        try:
            if os.name == "nt":
                os.startfile(path)
            elif path.is_dir():
                subprocess.Popen(["open" if sys.platform == "darwin" else "xdg-open", str(path)])
            else:
                if not webbrowser.open(path.as_uri()):
                    raise OSError(f"Could not open the report: {path}")
        except OSError as exc:
            messagebox.showerror("OHOBS Ingestion", str(exc), parent=self.root)

    def configure(self):
        dialog = tk.Toplevel(self.root)
        dialog.title("Ingestion settings")
        dialog.transient(self.root)
        dialog.resizable(False, False)
        dialog.configure(bg=PAPER)
        dialog.grab_set()
        grid = ttk.Frame(dialog, padding=16)
        grid.pack(fill="both", expand=True)
        values = {key: tk.StringVar(value=value) for key, value in self.settings.options().items()}
        for row, (key, title, picker) in enumerate(
            (
                ("inbox", "Inbox folder", "dir"),
                ("results", "Results folder", "dir"),
                ("pipeline_config", "OSP YAML profile", "file"),
                ("osp", "OSP executable (optional)", "file"),
                ("readiness", "Folder readiness", None),
                ("quiet_seconds", "Quiet period (seconds)", None),
                ("poll_seconds", "Scan interval (seconds)", None),
            )
        ):
            ttk.Label(grid, text=title).grid(row=row, column=0, sticky="w", padx=(0, 12), pady=5)
            if key == "readiness":
                ttk.Combobox(
                    grid,
                    values=("quiet", "marker"),
                    state="readonly",
                    textvariable=values[key],
                ).grid(row=row, column=1, sticky="ew")
            else:
                ttk.Entry(grid, textvariable=values[key], width=46).grid(row=row, column=1, sticky="ew")
            if picker:
                ttk.Button(
                    grid,
                    text="Browse…",
                    command=lambda k=key, p=picker: pick(k, p),
                ).grid(row=row, column=2, padx=(7, 0), sticky="ew")

        def pick(key, picker):
            choose = filedialog.askdirectory if picker == "dir" else filedialog.askopenfilename
            result = choose(parent=dialog, initialdir=self.settings.file.parent)
            if result:
                values[key].set(result)

        def save():
            try:
                options = {key: var.get() for key, var in values.items()}
                for key in ("quiet_seconds", "poll_seconds"):
                    try:
                        options[key] = int(options[key])
                    except ValueError as exc:
                        raise ValueError(f"{key} must be a positive integer.") from exc
                settings = Settings.from_options(self.settings.file, options)
                journal = Journal(settings.results)
                settings.save()
            except (OSError, ValueError, sqlite3.Error) as exc:
                messagebox.showerror("Ingestion settings", str(exc), parent=dialog)
                return
            self.settings, self.journal = settings, journal
            self.update_inbox()
            self.visible_runs = None
            self.refresh()
            self.append("Settings saved.")
            dialog.destroy()

        ttk.Label(
            grid,
            text="Quiet waits for unchanged FITS files. Marker waits for a .ready file inside each session.",
            wraplength=485,
        ).grid(row=7, column=0, columnspan=3, sticky="w", pady=(9, 10))
        ttk.Button(grid, text="Cancel", command=dialog.destroy).grid(
            row=8, column=1, sticky="e", padx=(0, 7)
        )
        ttk.Button(grid, text="Save", style="Primary.TButton", command=save).grid(
            row=8, column=2, sticky="ew"
        )
        dialog.bind("<Escape>", lambda _event: dialog.destroy())

    def close(self):
        if not self.tasks:
            self.root.destroy()
            return
        if not self.closing:
            self.closing = True
            for stop in self.tasks.values():
                stop.set()
            self.append("Closing after any active session finishes.")
            self.update_controls()


def launch(settings: Settings):
    root = tk.Tk()
    App(root, settings)
    root.mainloop()
