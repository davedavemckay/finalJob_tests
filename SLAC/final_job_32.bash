#!/bin/bash

set -e
set -x
qgraphFile=$1
butlerConfig=$2
work_dir=$3
output=$4
butler --long-log --log-level=VERBOSE aggregate-graph ${qgraphFile} ${butlerConfig} -j 32 --register-dataset-types --update-output-chain --worker-log-dir ${work_dir} --output ${output}

#/sdf/group/rubin/shared/campaigns/users/usdf-cm/lsstcam_drp_w_2026_48_1795813721/step/STEP_4C.v1/group/STEP_4C_group_001.v1/submit/jobs/finalJob --output /sdf/group/rubin/shared/campaigns/users/usdf-cm/lsstcam_drp_w_2026_48_1795813721/step/STEP_4C.v1/group/STEP_4C_group_001.v1/submit/LSSTCam_runs_DRP_w_2026_48_DM_57263_STEP_4C_001_version_1_prov.qg