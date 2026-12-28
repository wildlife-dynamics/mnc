from importlib.resources import as_file, files
from pathlib import Path
from typing import Annotated, Literal, get_args

from pydantic import Field
from wt_registry import register

# Files shipped in ecoscope_workflows_ext_mnc/data/. They're part of the package
# release, so they're versioned and reviewed with it instead of being downloaded
# from Dropbox at run time.
#   mnc_conservancy.gpkg: the conservancies around Mara North, with grazing zones
#     (columns name, grazing_zone, block; EPSG:4326).
#   mnc_across_the_river_parcels.gpkg: the parcels across the Mara river
#     (columns NAME, LEASE CODE, Across_riv; EPSG:32736).
#   mara_north_event_template.docx: the overall report's Word template (docxtpl
#     placeholders; see tasks/reporting/_overall_report.py). Kept as MNC gave it,
#     embedded fonts included.
MncFile = Literal[
    "mnc_conservancy.gpkg",
    "mnc_across_the_river_parcels.gpkg",
    "mara_north_event_template.docx",
]
MNC_FILES: tuple[str, ...] = get_args(MncFile)


@register()
def load_mnc_file(
    filename: Annotated[MncFile, Field(description="The packaged file to use.")],
) -> Annotated[str, Field(description="Local path to the packaged file.")]:
    """Return the local path of a file shipped with ext-mnc.

    Replaces downloading the Mara North map layers at run time: the file is read
    from the installed package, so it works the same on desktop and on
    ecoscope-web, without network access.
    """
    if filename not in MNC_FILES:
        raise ValueError(f"Unknown MNC file {filename!r}. Available: {', '.join(MNC_FILES)}")
    resource = files("ecoscope_workflows_ext_mnc") / "data" / filename
    # Installed packages are plain folders, so as_file yields the real file path.
    with as_file(resource) as path:
        local = Path(path)
    if not local.is_file():
        raise FileNotFoundError(f"Packaged file is missing: {local}")
    return str(local.resolve())
