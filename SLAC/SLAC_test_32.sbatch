#!/bin/bash
#SBATCH --job-name=finalJob-slac-test-32
#SBATCH --account=rubin:developers
#SBATCH --partition=milano
#SBATCH --qos=normal
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=32
#SBATCH --mem=128G
#SBATCH --time=04:00:00
#SBATCH --output=SLAC_test_32-%j.out
#SBATCH --error=SLAC_test_32-%j.err

# Submit with:
#   sbatch SLAC/SLAC_test_32.sbatch <qgraphFile> <butlerConfig>
#
# To check which --account values you can use on S3DF, run:
#   sacctmgr show assoc user=$USER format=account%30,partition%15,qos%30

set -euo pipefail

QGRAPH_FILE="/sdf/group/rubin/shared/campaigns/users/usdf-cm/lsstcam_drp_w_2026_48_1795813721/step/STEP_4C.v1/group/STEP_4C_group_001.v1/submit/LSSTCam_runs_DRP_w_2026_48_DM_57263_STEP_4C_001_version_1.qg"
BUTLER_CONFIG="dp2_prep"
WORK_DIR=/sdf/data/rubin/user/dmckayuk/lsst_devel/finalJob_IO/multisite/SLAC/32
OUTPUT=${WORK_DIR}/output.qg

echo "Host: $(hostname)"
echo "Job ID: ${SLURM_JOB_ID:-local}"
echo "CPUs: ${SLURM_CPUS_PER_TASK:-32}"
echo "Start: $(date -u +%Y-%m-%dT%H:%M:%SZ)"

# Ensure the LSST stack is loaded if `butler` is not already in PATH
if ! command -v butler >/dev/null 2>&1; then
    LSST_VERSION="${LSST_VERSION:-w_2026_49}"
    source "/cvmfs/sw.lsst.eu/almalinux-x86_64/lsst_distrib/${LSST_VERSION}/loadLSST.bash"
    setup lsst_distrib
fi

# Print lsst.resources version info for log verification
python -c "import lsst.resources; print(lsst.resources.__file__, getattr(lsst.resources, '__version__', None))"
eups list -s resources

# Locate final_job_32.bash whether submitted from repo root or SLAC/
SUBMIT_DIR="${SLURM_SUBMIT_DIR:-$(pwd)}"
if [ -f "${SUBMIT_DIR}/final_job_32.bash" ]; then
    FINAL_JOB_SCRIPT="${SUBMIT_DIR}/final_job_32.bash"
elif [ -f "${SUBMIT_DIR}/SLAC/final_job_32.bash" ]; then
    FINAL_JOB_SCRIPT="${SUBMIT_DIR}/SLAC/final_job_32.bash"
else
    echo "Error: could not find final_job_32.bash relative to ${SUBMIT_DIR}" >&2
    exit 1
fi

bash "${FINAL_JOB_SCRIPT}" "${QGRAPH_FILE}" "${BUTLER_CONFIG}" "${WORK_DIR}" "${OUTPUT}"

echo "End: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
