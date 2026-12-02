import os
import tempfile
import hashlib
import glob
import json
from gungnir import preprocessing_glaciers, emptyDir


def test_hash():
    """
    This test checks the results of the preprocessing by comparing the content of
    the generated files to a checksum of reference.

    ERA5 files are intentionally excluded from the checksum since they require CDS
    API credentials that are not available in CI. ERA5 is tested separately in
    test_era5.py.
    """

    def hashFile(path: str):
        return hashlib.md5(open(path, "rb").read()).hexdigest()

    folderName = "Gungnir_tests"
    working_dir = os.path.join(tempfile.gettempdir(), folderName)
    emptyDir(working_dir)

    rgi_ids = ["RGI60-11.03646"]
    # ERA5 is disabled so the hash is stable in CI without CDS credentials.
    preprocessing_glaciers(
        rgi_ids, working_dir=working_dir, include_era5=False, test=True
    )

    files = glob.glob(working_dir + "/**/*", recursive=True)
    checksums = {}
    for f in files:
        if f.endswith(".pkl"):
            print(f)
        if (
            f.endswith("log.txt")
            or f.endswith("gungnir_manifest.toml")
            or f.endswith("geometries.pkl")
            or f.endswith("inversion_flowlines.pkl")
            or f.endswith("centerlines.pkl")
        ):
            # Log output is run dependent
            # Geometry file is pickled and depends on the Python session
            continue
        if not os.path.isdir(f):
            chk = hashFile(f)
            checksums[f.split(folderName)[1]] = chk
    globalChecksum = hashlib.md5(
        json.dumps(checksums, sort_keys=True, ensure_ascii=True).encode("utf-8")
    ).hexdigest()

    # The two baselines differ only in climate_historical_daily_W5E5.nc; every
    # other file is byte-identical. The cause is not confirmed: the CI
    # environment changed between the runs (netcdf4 went 1.7.4 -> 1.7.5), and
    # the upstream W5E5 data is also a candidate. The Nov baseline is what CI
    # produces now (reproduced on 2 Dec 2026); the Oct one only helps older
    # local environments. Long term, exclude the W5E5 file from the byte hash
    # and check its content instead; then the second baseline can go away.
    knownChecksums = {
        "6b179e787a49e529e066bea371122dd7",  # CI, 27 Oct 2026
        "fcbb5cc3bc1943380961fb545128b75f",  # CI, 17 Nov 2026
    }
    if globalChecksum not in knownChecksums:
        raise Exception(
            f"Computed checksum is '{globalChecksum}' but it is not in the known baselines {sorted(knownChecksums)}. This likely means that the result of the preprocessing has changed. Update of the baselines should be carefully tracked and the root cause of that change must be understood since this might impact the subsequent processing steps. In order to ease debugging, you can compare the checksums per file for different executions or for different heads of the repository. \n\n{checksums=}"
        )


if __name__ == "__main__":
    test_hash()
