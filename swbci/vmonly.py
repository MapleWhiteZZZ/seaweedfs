"""The tests that use this import the kernel of the machine they run on: only on a machine that is thrown away after the job."""
import os, sys
if os.environ.get('GITHUB_ACTIONS') != 'true': sys.exit('refused: this test mounts disks and connects NVMe/TCP and iSCSI; run it on a throw-away machine')
