#!/usr/bin/env python3
"""QA JSONL Search Tool - GUI for searching large JSONL files with schema autocomplete."""

import flet as ft
import json
import csv
import os
import sys
import threading
import subprocess
from pathlib import Path
from typing import Generator
from dataclasses import dataclass


# ============== NATIVE FILE DIALOG (macOS) ==============

def native_file_dialog() -> str | None:
    """Open native macOS file dialog using osascript. Returns file path or None."""
    if sys.platform != "darwin":
        return None

    script = '''
    tell application "System Events"
        activate
        set theFile to choose file with prompt "Select a JSONL file" of type {"jsonl", "json", "public.json"}
        return POSIX path of theFile
    end tell
    '''
    try:
        result = subprocess.run(
            ["osascript", "-e", script],
            capture_output=True,
            text=True,
            timeout=60
        )
        if result.returncode == 0 and result.stdout.strip():
            return result.stdout.strip()
    except Exception:
        pass
    return None

# ============== SCHEMA PARSING ==============

SCHEMA_PATHS = [
    # All valid field paths extracted from schema.json
    "networks.name",
    "networks.tier",
    "provider.npi",
    "provider.unparsed_name",
    "provider.provider_type",
    "provider.gender",
    "provider.facility_name",
    "provider.first_name",
    "provider.middle_name",
    "provider.last_name",
    "provider.title",
    "provider.suffix",
    "provider.license_number",
    "provider.rating.score",
    "provider.rating.scale",
    "addresses.street_line_1",
    "addresses.street_line_2",
    "addresses.city",
    "addresses.state",
    "addresses.zip",
    "addresses.office_name",
    "addresses.address_string",
    "addresses.pcp",
    "addresses.pcp_id",
    "addresses.accepting_new_patients",
    "addresses.external_id",
    "addresses.phones.type",
    "addresses.phones.value",
    "addresses.languages.name",
    "addresses.languages.type",
    "specialties.name",
    "group_affiliations.name",
    "hospital_affiliations.name",
]


def parse_schema_paths(schema_path: str) -> list[str]:
    """Parse schema.json to extract all valid field paths dynamically."""
    try:
        with open(schema_path) as f:
            schema = json.load(f)

        paths = []
        definitions = schema.get("definitions", {})

        def extract_paths(obj: dict, prefix: str = "", visited: set = None):
            if visited is None:
                visited = set()

            props = obj.get("properties", {})
            for key, value in props.items():
                current_path = f"{prefix}.{key}" if prefix else key
                paths.append(current_path)

                # Handle nested objects
                if "properties" in value:
                    extract_paths(value, current_path, visited)

                # Handle arrays with $ref
                if "items" in value and "$ref" in value.get("items", {}):
                    ref_name = value["items"]["$ref"].split("/")[-1]
                    if ref_name not in visited and ref_name in definitions:
                        visited.add(ref_name)
                        extract_paths(definitions[ref_name], current_path, visited)

                # Handle direct $ref
                if "$ref" in value:
                    ref_name = value["$ref"].split("/")[-1]
                    if ref_name not in visited and ref_name in definitions:
                        visited.add(ref_name)
                        extract_paths(definitions[ref_name], current_path, visited)

        extract_paths(schema)
        return sorted(set(paths))
    except Exception:
        return SCHEMA_PATHS  # Fallback to hardcoded paths


# ============== STREAMING FILE PROCESSING ==============


@dataclass
class SearchProgress:
    """Track search progress for UI updates."""

    lines_processed: int = 0
    matches_found: int = 0
    total_lines: int = 0
    cancelled: bool = False


def count_lines(file_path: str) -> int:
    """Quick line count for progress estimation."""
    count = 0
    with open(file_path, "rb") as f:
        for _ in f:
            count += 1
    return count


def get_nested_value(obj: dict, path: str) -> tuple:
    """Get value from nested dictionary using dot notation path."""
    parts = path.split(".")
    current = obj
    for i, part in enumerate(parts):
        if isinstance(current, list):
            all_values = []
            remaining_path = ".".join(parts[i:])
            for item in current:
                nested_value, value_type = get_nested_value(item, remaining_path)
                if nested_value is not False:
                    if isinstance(nested_value, list):
                        all_values.extend(nested_value)
                    else:
                        all_values.append(nested_value)
            return all_values if all_values else False, list if all_values else None
        elif isinstance(current, dict) and part in current:
            current = current[part]
        else:
            return False, None
    return current, type(current) if current is not None else None


def search_jsonl_streaming(
    file_path: str,
    field_paths: list[str],
    search_values: list[str],
    progress: SearchProgress,
    max_results: int = 100000,
) -> Generator[dict, None, None]:
    """
    Stream search results from JSONL file.

    Memory efficient: yields one result at a time.
    Supports cancellation via progress.cancelled flag.
    """
    with open(file_path, "r") as file:
        for line in file:
            if progress.cancelled:
                return

            progress.lines_processed += 1

            try:
                data = json.loads(line)
            except json.JSONDecodeError:
                continue

            matches = True
            for field_path, search_value in zip(field_paths, search_values):
                value, value_type = get_nested_value(data, field_path)

                if value is False:
                    matches = False
                    break

                # Case-insensitive comparison
                search_lower = str(search_value).lower()

                if value_type == list or isinstance(value, list):
                    # Check if any value in list matches
                    if not any(search_lower in str(v).lower() for v in value):
                        matches = False
                        break
                else:
                    if search_lower not in str(value).lower():
                        matches = False
                        break

            if matches:
                progress.matches_found += 1
                yield data

                if progress.matches_found >= max_results:
                    return


def extract_provider_ids_streaming(
    file_path: str,
    field_paths: list[str],
    search_values: list[str],
    progress: SearchProgress,
    store_records: bool = False,
) -> tuple[set[tuple], dict[tuple, dict]]:
    """
    Extract (NPI, unparsed_name) tuples from JSONL file.

    Memory efficient: only stores identifiers, not full records.
    If store_records=True, also returns a dict mapping ID tuples to full records.
    """
    ids = set()
    records = {}  # Only populated if store_records=True

    with open(file_path, "r") as file:
        for line in file:
            if progress.cancelled:
                return ids, records

            progress.lines_processed += 1

            try:
                data = json.loads(line)
            except json.JSONDecodeError:
                continue

            # Apply filter if provided
            if field_paths:
                matches = True
                for field_path, search_value in zip(field_paths, search_values):
                    value, value_type = get_nested_value(data, field_path)
                    if value is False:
                        matches = False
                        break
                    search_lower = str(search_value).lower()
                    if value_type == list or isinstance(value, list):
                        if not any(search_lower in str(v).lower() for v in value):
                            matches = False
                            break
                    else:
                        if search_lower not in str(value).lower():
                            matches = False
                            break
                if not matches:
                    continue

            # Extract provider identity
            provider = data.get("provider", {})
            npi = provider.get("npi")
            name = provider.get("unparsed_name")

            if name:  # At minimum need a name
                id_tuple = (npi, name)
                ids.add(id_tuple)
                if store_records:
                    records[id_tuple] = data

    return ids, records


# ============== JSON VIEWER DIALOG ==============

# Color scheme for JSON syntax highlighting
JSON_COLORS = {
    "key": ft.Colors.CYAN_400,        # Keys
    "string": ft.Colors.GREEN_400,     # String values
    "number": ft.Colors.ORANGE_400,    # Numbers
    "boolean": ft.Colors.PURPLE_300,   # true/false
    "null": ft.Colors.GREY_500,        # null
    "bracket": ft.Colors.YELLOW_400,   # {} []
    "colon": ft.Colors.WHITE,          # :
}


def build_json_tree(data, key: str = None, indent: int = 0, page: ft.Page = None) -> ft.Control:
    """
    Recursively build a collapsible JSON tree view.

    Args:
        data: The JSON data (dict, list, or primitive)
        key: The key name (for dict items)
        indent: Current indentation level
        page: Flet page reference for updates

    Returns:
        A Flet control representing the JSON structure
    """
    indent_width = indent * 16

    # Build key prefix if present
    key_controls = []
    if key is not None:
        # Array indices don't get quotes, regular keys do
        is_array_index = key.startswith("[") and key.endswith("]")
        if is_array_index:
            key_controls = [
                ft.Text(key, color=ft.Colors.GREY_500, size=12, font_family="monospace"),
                ft.Text(" ", color=JSON_COLORS["colon"], size=13, font_family="monospace"),
            ]
        else:
            key_controls = [
                ft.Text(f'"{key}"', color=JSON_COLORS["key"], size=13, font_family="monospace"),
                ft.Text(": ", color=JSON_COLORS["colon"], size=13, font_family="monospace"),
            ]

    # Handle dict (object)
    if isinstance(data, dict):
        if not data:
            # Empty object
            return ft.Row(
                [
                    ft.Container(width=indent_width),
                    *key_controls,
                    ft.Text("{}", color=JSON_COLORS["bracket"], size=13, font_family="monospace"),
                ],
                spacing=0,
            )

        # Non-empty object - collapsible
        children = [
            build_json_tree(v, k, 0, page)
            for k, v in data.items()
        ]

        title_row = ft.Row(
            [
                *key_controls,
                ft.Text("{", color=JSON_COLORS["bracket"], size=13, font_family="monospace"),
                ft.Text(f" {len(data)} keys ", color=ft.Colors.GREY_500, size=11, italic=True),
                ft.Text("}", color=JSON_COLORS["bracket"], size=13, font_family="monospace"),
            ],
            spacing=0,
        )

        return ft.Container(
            content=ft.ExpansionTile(
                title=title_row,
                controls_padding=ft.padding.only(left=20),
                initially_expanded=indent < 1,  # Expand first level by default
                dense=True,
                tile_padding=ft.padding.symmetric(vertical=2, horizontal=0),
                controls=[
                    ft.Column(children, spacing=0)
                ],
            ),
            padding=ft.padding.only(left=indent_width),
        )

    # Handle list (array)
    elif isinstance(data, list):
        if not data:
            # Empty array
            return ft.Row(
                [
                    ft.Container(width=indent_width),
                    *key_controls,
                    ft.Text("[]", color=JSON_COLORS["bracket"], size=13, font_family="monospace"),
                ],
                spacing=0,
            )

        # Non-empty array - collapsible
        children = [
            build_json_tree(item, f"[{i}]", 0, page)
            for i, item in enumerate(data)
        ]

        title_row = ft.Row(
            [
                *key_controls,
                ft.Text("[", color=JSON_COLORS["bracket"], size=13, font_family="monospace"),
                ft.Text(f" {len(data)} items ", color=ft.Colors.GREY_500, size=11, italic=True),
                ft.Text("]", color=JSON_COLORS["bracket"], size=13, font_family="monospace"),
            ],
            spacing=0,
        )

        return ft.Container(
            content=ft.ExpansionTile(
                title=title_row,
                controls_padding=ft.padding.only(left=20),
                initially_expanded=indent < 1,
                dense=True,
                tile_padding=ft.padding.symmetric(vertical=2, horizontal=0),
                controls=[
                    ft.Column(children, spacing=0)
                ],
            ),
            padding=ft.padding.only(left=indent_width),
        )

    # Handle string
    elif isinstance(data, str):
        # Truncate very long strings for display
        display_str = data if len(data) <= 100 else data[:100] + "..."
        return ft.Row(
            [
                ft.Container(width=indent_width),
                *key_controls,
                ft.Text(
                    f'"{display_str}"',
                    color=JSON_COLORS["string"],
                    size=13,
                    font_family="monospace",
                    selectable=True,
                    tooltip=data if len(data) > 100 else None,
                ),
            ],
            spacing=0,
        )

    # Handle number
    elif isinstance(data, (int, float)):
        return ft.Row(
            [
                ft.Container(width=indent_width),
                *key_controls,
                ft.Text(str(data), color=JSON_COLORS["number"], size=13, font_family="monospace"),
            ],
            spacing=0,
        )

    # Handle boolean
    elif isinstance(data, bool):
        return ft.Row(
            [
                ft.Container(width=indent_width),
                *key_controls,
                ft.Text(
                    str(data).lower(),
                    color=JSON_COLORS["boolean"],
                    size=13,
                    font_family="monospace",
                ),
            ],
            spacing=0,
        )

    # Handle null
    elif data is None:
        return ft.Row(
            [
                ft.Container(width=indent_width),
                *key_controls,
                ft.Text("null", color=JSON_COLORS["null"], size=13, font_family="monospace"),
            ],
            spacing=0,
        )

    # Fallback for other types
    else:
        return ft.Row(
            [
                ft.Container(width=indent_width),
                *key_controls,
                ft.Text(str(data), color=ft.Colors.WHITE, size=13, font_family="monospace"),
            ],
            spacing=0,
        )


def show_json_dialog(page: ft.Page, title: str, data: dict):
    """Display a modal dialog with collapsible JSON tree view and syntax highlighting."""
    json_text = json.dumps(data, indent=2, ensure_ascii=False)

    # State for view mode
    view_mode = {"tree": True}

    def close_dialog(e):
        dialog.open = False
        page.update()

    def copy_to_clipboard(e):
        page.set_clipboard(json_text)
        copy_btn.text = "Copied!"
        page.update()

    def toggle_view(e):
        view_mode["tree"] = not view_mode["tree"]
        if view_mode["tree"]:
            toggle_btn.text = "Raw JSON"
            toggle_btn.icon = ft.Icons.CODE
            content_container.content = tree_view
        else:
            toggle_btn.text = "Tree View"
            toggle_btn.icon = ft.Icons.ACCOUNT_TREE
            content_container.content = raw_view
        page.update()

    def expand_all(e):
        """Expand all nodes - rebuild tree with all expanded"""
        def set_expanded(control, expanded=True):
            if isinstance(control, ft.ExpansionTile):
                control.initially_expanded = expanded
            if hasattr(control, 'controls'):
                for child in control.controls:
                    set_expanded(child, expanded)
            if hasattr(control, 'content'):
                set_expanded(control.content, expanded)
        set_expanded(tree_view)
        page.update()

    def collapse_all(e):
        """Collapse all nodes"""
        def set_collapsed(control):
            if isinstance(control, ft.ExpansionTile):
                control.initially_expanded = False
            if hasattr(control, 'controls'):
                for child in control.controls:
                    set_collapsed(child)
            if hasattr(control, 'content'):
                set_collapsed(control.content)
        set_collapsed(tree_view)
        page.update()

    copy_btn = ft.ElevatedButton(
        "Copy JSON", icon=ft.Icons.COPY, on_click=copy_to_clipboard
    )

    toggle_btn = ft.ElevatedButton(
        "Raw JSON", icon=ft.Icons.CODE, on_click=toggle_view
    )

    expand_btn = ft.IconButton(
        ft.Icons.UNFOLD_MORE, tooltip="Expand All", on_click=expand_all
    )

    collapse_btn = ft.IconButton(
        ft.Icons.UNFOLD_LESS, tooltip="Collapse All", on_click=collapse_all
    )

    # Build tree view
    tree_view = ft.Container(
        content=ft.Column(
            [build_json_tree(data, None, 0, page)],
            scroll=ft.ScrollMode.AUTO,
            spacing=0,
        ),
        bgcolor=ft.Colors.GREY_900,
        padding=15,
        border_radius=5,
    )

    # Raw JSON view
    raw_view = ft.Container(
        content=ft.Text(
            json_text,
            selectable=True,
            font_family="monospace",
            size=12,
        ),
        bgcolor=ft.Colors.GREY_900,
        padding=15,
        border_radius=5,
    )

    content_container = ft.Container(
        content=tree_view,
        expand=True,
    )

    dialog = ft.AlertDialog(
        modal=True,
        title=ft.Row([
            ft.Text(title, size=16, weight=ft.FontWeight.BOLD, expand=True),
            expand_btn,
            collapse_btn,
        ]),
        content=ft.Container(
            content=ft.Column(
                [content_container],
                scroll=ft.ScrollMode.AUTO,
            ),
            width=750,
            height=550,
        ),
        actions=[
            toggle_btn,
            copy_btn,
            ft.TextButton("Close", on_click=close_dialog),
        ],
        actions_alignment=ft.MainAxisAlignment.END,
    )

    page.overlay.append(dialog)
    dialog.open = True
    page.update()


# ============== MAIN APPLICATION ==============


def main(page: ft.Page):
    page.title = "QA JSONL Tool"
    page.window.width = 1100
    page.window.height = 750
    page.padding = 20

    # Try to load schema paths from file
    schema_file = Path(__file__).parent / "schema.json"
    field_paths_list = (
        parse_schema_paths(str(schema_file)) if schema_file.exists() else SCHEMA_PATHS
    )

    # ========== SEARCH TAB ==========
    search_file_path = ft.TextField(
        label="JSONL File (paste path or use Browse)",
        hint_text="/path/to/file.jsonl",
        expand=True,
    )
    search_file_picker = ft.FilePicker()
    search_criteria: list[tuple] = []
    search_results: list[dict] = []
    search_progress = SearchProgress()
    search_thread = None

    criteria_column = ft.Column(spacing=10)
    results_table = ft.DataTable(
        columns=[
            ft.DataColumn(ft.Text("NPI")),
            ft.DataColumn(ft.Text("Name")),
            ft.DataColumn(ft.Text("Type")),
            ft.DataColumn(ft.Text("State")),
            ft.DataColumn(ft.Text("View")),  # JSON viewer column
        ],
        rows=[],
    )
    results_container = ft.Container(
        content=ft.Column([results_table], scroll=ft.ScrollMode.AUTO),
        height=280,
        border=ft.border.all(1, ft.Colors.GREY_400),
        border_radius=5,
        padding=10,
    )
    search_status = ft.Text("")
    search_progress_bar = ft.ProgressBar(visible=False, width=400)
    search_cancel_btn = ft.ElevatedButton(
        "Cancel", visible=False, bgcolor=ft.Colors.RED_400
    )

    def on_search_file_picked(e: ft.FilePickerResultEvent):
        if e.files and e.files[0].path:
            search_file_path.value = e.files[0].path
            # Show file size
            try:
                size_mb = os.path.getsize(e.files[0].path) / (1024 * 1024)
                search_status.value = f"File loaded: {size_mb:.1f} MB"
            except Exception:
                search_status.value = "File selected"
            page.update()

    search_file_picker.on_result = on_search_file_picked
    page.overlay.append(search_file_picker)

    def add_criteria(e):
        field_input = ft.TextField(
            label="Field path",
            hint_text="Type to search fields...",
            expand=True,
        )
        field_dropdown = ft.Dropdown(
            label="Or select",
            options=[ft.dropdown.Option(p) for p in field_paths_list],
            width=250,
            on_change=lambda ev: setattr(field_input, "value", ev.control.value)
            or page.update(),
        )
        value_input = ft.TextField(
            label="Value", hint_text="Search value", expand=True
        )

        row = ft.Row(
            [
                field_input,
                field_dropdown,
                value_input,
                ft.IconButton(ft.Icons.DELETE, on_click=lambda _: remove_criteria(row)),
            ]
        )
        search_criteria.append((field_input, field_dropdown, value_input))
        criteria_column.controls.append(row)
        page.update()

    def remove_criteria(row):
        idx = criteria_column.controls.index(row)
        criteria_column.controls.remove(row)
        search_criteria.pop(idx)
        page.update()

    def cancel_search(e):
        nonlocal search_progress
        search_progress.cancelled = True
        search_status.value = "Cancelling..."
        page.update()

    search_cancel_btn.on_click = cancel_search

    def do_search(e):
        nonlocal search_results, search_progress, search_thread

        if not search_file_path.value:
            search_status.value = "Please select a file first"
            page.update()
            return

        # Get field paths from either text input or dropdown
        field_paths = []
        search_values = []
        for field_input, field_dropdown, value_input in search_criteria:
            field = field_input.value or field_dropdown.value
            value = value_input.value
            if field and value:
                field_paths.append(field)
                search_values.append(value)

        if not field_paths:
            search_status.value = "Please add at least one search criterion"
            page.update()
            return

        # Reset progress
        search_progress = SearchProgress()
        search_results = []

        # Show progress UI
        search_progress_bar.visible = True
        search_cancel_btn.visible = True
        search_status.value = "Counting lines..."
        page.update()

        def run_search():
            nonlocal search_results
            try:
                # Count lines for progress
                search_progress.total_lines = count_lines(search_file_path.value)

                # Collect results (limit to prevent memory issues)
                for result in search_jsonl_streaming(
                    search_file_path.value,
                    field_paths,
                    search_values,
                    search_progress,
                    max_results=50000,
                ):
                    search_results.append(result)

                    # Update UI periodically
                    if search_progress.matches_found % 100 == 0:
                        update_search_ui()

                # Final update
                update_search_ui(final=True)

            except Exception as ex:
                search_status.value = f"Error: {ex}"
                search_progress_bar.visible = False
                search_cancel_btn.visible = False
                page.update()

        def update_search_ui(final=False):
            if search_progress.total_lines > 0:
                progress_pct = (
                    search_progress.lines_processed / search_progress.total_lines
                )
                search_progress_bar.value = progress_pct

            status_parts = [f"Processed {search_progress.lines_processed:,} lines"]
            if search_progress.total_lines:
                status_parts.append(f"of {search_progress.total_lines:,}")
            status_parts.append(f"| Found {search_progress.matches_found:,} matches")

            if final:
                if search_progress.cancelled:
                    status_parts.append("(CANCELLED)")
                search_progress_bar.visible = False
                search_cancel_btn.visible = False

                # Update results table with JSON view buttons
                def create_view_button(record: dict):
                    def on_click(e):
                        name = record["provider"].get("unparsed_name", "Unknown")
                        show_json_dialog(page, f"Provider: {name[:50]}", record)

                    return ft.IconButton(
                        ft.Icons.VISIBILITY,
                        tooltip="View full JSON",
                        on_click=on_click,
                    )

                results_table.rows = [
                    ft.DataRow(
                        cells=[
                            ft.DataCell(
                                ft.Text(str(r["provider"].get("npi", "N/A")))
                            ),
                            ft.DataCell(
                                ft.Text(
                                    str(r["provider"].get("unparsed_name", "N/A"))[:40]
                                )
                            ),
                            ft.DataCell(
                                ft.Text(str(r["provider"].get("provider_type", "N/A")))
                            ),
                            ft.DataCell(
                                ft.Text(
                                    ", ".join(
                                        set(
                                            a.get("state", "")
                                            for a in r.get("addresses", [])
                                        )
                                    )[:10]
                                )
                            ),
                            ft.DataCell(create_view_button(r)),
                        ]
                    )
                    for r in search_results[:500]
                ]

                if len(search_results) > 500:
                    status_parts.append("(showing 500, export for all)")

            search_status.value = " ".join(status_parts)
            page.update()

        # Run in background thread
        search_thread = threading.Thread(target=run_search)
        search_thread.start()

    def export_search_results(e):
        if not search_results:
            search_status.value = "No results to export"
            page.update()
            return

        def save_file(ev: ft.FilePickerResultEvent):
            if ev.path:
                with open(ev.path, "w", newline="") as f:
                    writer = csv.DictWriter(
                        f,
                        fieldnames=[
                            "npi",
                            "unparsed_name",
                            "provider_type",
                            "states",
                            "networks",
                            "specialties",
                        ],
                    )
                    writer.writeheader()
                    for r in search_results:
                        writer.writerow(
                            {
                                "npi": r["provider"].get("npi"),
                                "unparsed_name": r["provider"].get("unparsed_name"),
                                "provider_type": r["provider"].get("provider_type"),
                                "states": ", ".join(
                                    set(
                                        a.get("state", "")
                                        for a in r.get("addresses", [])
                                    )
                                ),
                                "networks": ", ".join(
                                    n.get("name", "") for n in r.get("networks", [])
                                )[:100],
                                "specialties": ", ".join(
                                    s.get("name", "") for s in r.get("specialties", [])
                                )[:100],
                            }
                        )
                search_status.value = (
                    f"Exported {len(search_results):,} results to {ev.path}"
                )
                page.update()

        save_picker = ft.FilePicker(on_result=save_file)
        page.overlay.append(save_picker)
        page.update()
        save_picker.save_file(file_name="search_results.csv")

    # Add initial criteria row
    add_criteria(None)

    search_tab = ft.Tab(
        text="Search",
        content=ft.Container(
            content=ft.Column(
                [
                    ft.Row(
                        [
                            search_file_path,
                            ft.ElevatedButton(
                                "Browse",
                                on_click=lambda _: search_file_picker.pick_files(),
                            ),
                        ]
                    ),
                    ft.Text(
                        "Search Criteria (field path + value):",
                        weight=ft.FontWeight.BOLD,
                    ),
                    criteria_column,
                    ft.Row(
                        [
                            ft.ElevatedButton(
                                "Add Criterion", on_click=add_criteria, icon=ft.Icons.ADD
                            ),
                            ft.ElevatedButton(
                                "Search",
                                on_click=do_search,
                                style=ft.ButtonStyle(bgcolor=ft.Colors.BLUE),
                                icon=ft.Icons.SEARCH,
                            ),
                            ft.ElevatedButton(
                                "Export CSV",
                                on_click=export_search_results,
                                icon=ft.Icons.DOWNLOAD,
                            ),
                            search_cancel_btn,
                        ]
                    ),
                    ft.Row([search_progress_bar]),
                    search_status,
                    ft.Text("Results:", weight=ft.FontWeight.BOLD),
                    results_container,
                ],
                spacing=10,
            ),
            padding=20,
        ),
    )

    # ========== DROP CHECKER TAB ==========
    prev_file_path = ft.TextField(
        label="Previous JSONL File (paste path or use Browse)",
        hint_text="/path/to/previous.jsonl",
        expand=True,
    )
    curr_file_path = ft.TextField(
        label="Current JSONL File (paste path or use Browse)",
        hint_text="/path/to/current.jsonl",
        expand=True,
    )
    prev_file_picker = ft.FilePicker()
    curr_file_picker = ft.FilePicker()
    drop_criteria: list[tuple] = []
    dropped_results: list[tuple] = []
    dropped_records: dict[tuple, dict] = {}  # Store full records for dropped providers
    drop_progress = SearchProgress()

    drop_criteria_column = ft.Column(spacing=10)
    dropped_table = ft.DataTable(
        columns=[
            ft.DataColumn(ft.Text("NPI")),
            ft.DataColumn(ft.Text("Name")),
            ft.DataColumn(ft.Text("View")),  # JSON viewer column
        ],
        rows=[],
    )
    dropped_container = ft.Container(
        content=ft.Column([dropped_table], scroll=ft.ScrollMode.AUTO),
        height=280,
        border=ft.border.all(1, ft.Colors.GREY_400),
        border_radius=5,
        padding=10,
    )
    drop_status = ft.Text("")
    drop_progress_bar = ft.ProgressBar(visible=False, width=400)
    drop_cancel_btn = ft.ElevatedButton(
        "Cancel", visible=False, bgcolor=ft.Colors.RED_400
    )

    def on_prev_file_picked(e: ft.FilePickerResultEvent):
        if e.files and e.files[0].path:
            prev_file_path.value = e.files[0].path
            try:
                size_mb = os.path.getsize(e.files[0].path) / (1024 * 1024)
                drop_status.value = f"Previous file: {size_mb:.1f} MB"
            except Exception:
                drop_status.value = "Previous file selected"
            page.update()

    def on_curr_file_picked(e: ft.FilePickerResultEvent):
        if e.files and e.files[0].path:
            curr_file_path.value = e.files[0].path
            try:
                size_mb = os.path.getsize(e.files[0].path) / (1024 * 1024)
                drop_status.value = f"Current file: {size_mb:.1f} MB"
            except Exception:
                drop_status.value = "Current file selected"
            page.update()

    prev_file_picker.on_result = on_prev_file_picked
    curr_file_picker.on_result = on_curr_file_picked
    page.overlay.extend([prev_file_picker, curr_file_picker])

    def add_drop_criteria(e):
        field_input = ft.TextField(
            label="Field path", hint_text="e.g., networks.name", expand=True
        )
        field_dropdown = ft.Dropdown(
            label="Or select",
            options=[ft.dropdown.Option(p) for p in field_paths_list],
            width=250,
            on_change=lambda ev: setattr(field_input, "value", ev.control.value)
            or page.update(),
        )
        value_input = ft.TextField(
            label="Value", hint_text="Filter value", expand=True
        )

        row = ft.Row(
            [
                field_input,
                field_dropdown,
                value_input,
                ft.IconButton(
                    ft.Icons.DELETE, on_click=lambda _: remove_drop_criteria(row)
                ),
            ]
        )
        drop_criteria.append((field_input, field_dropdown, value_input))
        drop_criteria_column.controls.append(row)
        page.update()

    def remove_drop_criteria(row):
        idx = drop_criteria_column.controls.index(row)
        drop_criteria_column.controls.remove(row)
        drop_criteria.pop(idx)
        page.update()

    def cancel_compare(e):
        nonlocal drop_progress
        drop_progress.cancelled = True
        drop_status.value = "Cancelling..."
        page.update()

    drop_cancel_btn.on_click = cancel_compare

    def do_compare(e):
        nonlocal dropped_results, dropped_records, drop_progress

        if not prev_file_path.value or not curr_file_path.value:
            drop_status.value = "Please select both files"
            page.update()
            return

        # Get filter criteria
        field_paths = []
        search_values = []
        for field_input, field_dropdown, value_input in drop_criteria:
            field = field_input.value or field_dropdown.value
            value = value_input.value
            if field and value:
                field_paths.append(field)
                search_values.append(value)

        drop_progress = SearchProgress()
        drop_progress_bar.visible = True
        drop_cancel_btn.visible = True
        drop_status.value = "Processing previous file..."
        page.update()

        def run_compare():
            nonlocal dropped_results, dropped_records
            try:
                # Extract IDs from previous file (store records for JSON viewing)
                prev_ids, prev_records = extract_provider_ids_streaming(
                    prev_file_path.value,
                    field_paths,
                    search_values,
                    drop_progress,
                    store_records=True,  # Store records for dropped provider viewing
                )

                if drop_progress.cancelled:
                    finalize_compare("Cancelled")
                    return

                drop_status.value = f"Found {len(prev_ids):,} providers in previous. Processing current..."
                page.update()

                # Reset progress for current file
                drop_progress.lines_processed = 0

                # Extract IDs from current file (no need to store records)
                curr_ids, _ = extract_provider_ids_streaming(
                    curr_file_path.value,
                    field_paths,
                    search_values,
                    drop_progress,
                    store_records=False,
                )

                if drop_progress.cancelled:
                    finalize_compare("Cancelled")
                    return

                # Calculate dropped
                dropped = prev_ids - curr_ids
                dropped_results = sorted(dropped, key=lambda x: (x[1] or "", x[0] or ""))

                # Store only the records for dropped providers (memory efficient)
                dropped_records = {k: v for k, v in prev_records.items() if k in dropped}

                finalize_compare(
                    f"Found {len(dropped_results):,} dropped providers (was {len(prev_ids):,}, now {len(curr_ids):,})"
                )

            except Exception as ex:
                finalize_compare(f"Error: {ex}")

        def finalize_compare(status_msg: str):
            drop_progress_bar.visible = False
            drop_cancel_btn.visible = False
            drop_status.value = status_msg

            # Create view buttons for dropped providers
            def create_drop_view_button(id_tuple: tuple):
                def on_click(e):
                    record = dropped_records.get(id_tuple)
                    if record:
                        name = id_tuple[1] or "Unknown"
                        show_json_dialog(page, f"Dropped: {name[:50]}", record)
                    else:
                        # Fallback if record not found
                        drop_status.value = "Record data not available"
                        page.update()

                return ft.IconButton(
                    ft.Icons.VISIBILITY,
                    tooltip="View full JSON",
                    on_click=on_click,
                )

            dropped_table.rows = [
                ft.DataRow(
                    cells=[
                        ft.DataCell(ft.Text(str(npi or "N/A"))),
                        ft.DataCell(ft.Text(str(name or "N/A")[:60])),
                        ft.DataCell(create_drop_view_button((npi, name))),
                    ]
                )
                for npi, name in dropped_results[:500]
            ]

            if len(dropped_results) > 500:
                drop_status.value += " (showing 500, export for all)"

            page.update()

        threading.Thread(target=run_compare).start()

    def export_dropped(e):
        if not dropped_results:
            drop_status.value = "No results to export"
            page.update()
            return

        def save_file(ev: ft.FilePickerResultEvent):
            if ev.path:
                with open(ev.path, "w", newline="") as f:
                    writer = csv.writer(f)
                    writer.writerow(["NPI", "Name"])
                    for npi, name in dropped_results:
                        writer.writerow([npi, name])
                drop_status.value = (
                    f"Exported {len(dropped_results):,} dropped providers to {ev.path}"
                )
                page.update()

        save_picker = ft.FilePicker(on_result=save_file)
        page.overlay.append(save_picker)
        page.update()
        save_picker.save_file(file_name="dropped_providers.csv")

    drop_checker_tab = ft.Tab(
        text="Drop Checker",
        content=ft.Container(
            content=ft.Column(
                [
                    ft.Row(
                        [
                            prev_file_path,
                            ft.ElevatedButton(
                                "Browse",
                                on_click=lambda _: prev_file_picker.pick_files(),
                            ),
                        ]
                    ),
                    ft.Row(
                        [
                            curr_file_path,
                            ft.ElevatedButton(
                                "Browse",
                                on_click=lambda _: curr_file_picker.pick_files(),
                            ),
                        ]
                    ),
                    ft.Text(
                        "Filter Criteria (optional - filter both files):",
                        weight=ft.FontWeight.BOLD,
                    ),
                    drop_criteria_column,
                    ft.Row(
                        [
                            ft.ElevatedButton(
                                "Add Filter",
                                on_click=add_drop_criteria,
                                icon=ft.Icons.ADD,
                            ),
                            ft.ElevatedButton(
                                "Compare",
                                on_click=do_compare,
                                style=ft.ButtonStyle(bgcolor=ft.Colors.BLUE),
                                icon=ft.Icons.COMPARE_ARROWS,
                            ),
                            ft.ElevatedButton(
                                "Export CSV",
                                on_click=export_dropped,
                                icon=ft.Icons.DOWNLOAD,
                            ),
                            drop_cancel_btn,
                        ]
                    ),
                    ft.Row([drop_progress_bar]),
                    drop_status,
                    ft.Text("Dropped Providers:", weight=ft.FontWeight.BOLD),
                    dropped_container,
                ],
                spacing=10,
            ),
            padding=20,
        ),
    )

    # ========== MAIN LAYOUT ==========
    tabs = ft.Tabs(
        tabs=[search_tab, drop_checker_tab],
        expand=True,
    )

    page.add(tabs)


if __name__ == "__main__":
    ft.app(target=main)
