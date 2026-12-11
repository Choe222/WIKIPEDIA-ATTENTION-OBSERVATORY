import io
from pathlib import Path
import zipfile

from scripts.emr_artifacts import ENTRY_POINTS, build_artifacts, upload_artifacts


def test_bundle_is_deterministic_and_versions_shared_code(tmp_path):
    jobs = tmp_path / 'processing/spark/jobs'
    common = tmp_path / 'processing/common'
    jobs.mkdir(parents=True)
    common.mkdir()
    for name in ENTRY_POINTS:
        (jobs / name).write_text('print("job")\n')
    (common / 'normalization.py').write_text('VALUE = 1\n')
    first, files = build_artifacts(tmp_path)
    assert build_artifacts(tmp_path) == (first, files)
    with zipfile.ZipFile(io.BytesIO(files['common.zip'])) as archive:
        assert archive.read('processing/common/normalization.py') == b'VALUE = 1\n'
        assert 'processing/__init__.py' in archive.namelist()
    (common / 'normalization.py').write_text('VALUE = 2\n')
    assert build_artifacts(tmp_path)[0] != first
    writes = []
    class S3:
        def put_object(self, **kwargs):
            writes.append(kwargs)
    root = upload_artifacts(S3(), 'test-bucket', tmp_path)
    assert len(writes) == len(ENTRY_POINTS) + 1
    assert all('s3://test-bucket/' + item['Key'] == root + '/' + Path(item['Key']).name for item in writes)


def test_artifact_cli_dry_run_needs_no_aws(tmp_path):
    import os
    import subprocess
    import sys
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        [sys.executable, str(root / 'scripts/emr_artifacts.py'), '--bucket', 'test',
         '--profile', 'profile-that-does-not-exist', '--dry-run'],
        cwd=tmp_path, env={**os.environ, 'AWS_EC2_METADATA_DISABLED': 'true'},
        capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr
    digest, _ = build_artifacts(root)
    assert result.stdout.strip() == f's3://test/jobs/artifacts/{digest}'


def test_submit_driver_includes_matching_shared_bundle():
    from scripts.hourly_orchestrator import build_emr_spark_submit_driver
    uri = 's3://bucket/jobs/artifacts/abc/silver_pageviews.py'
    driver = build_emr_spark_submit_driver(uri, [])['sparkSubmit']
    assert driver['entryPoint'] == uri
    assert '--py-files s3://bucket/jobs/artifacts/abc/common.zip' in driver['sparkSubmitParameters']
