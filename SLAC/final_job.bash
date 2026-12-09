#!/bin/bash

set -e
set -x
qgraphFile=$1
butlerConfig=$2
work_dir=$3
output=$4
butler --long-log --log-level=VERBOSE aggregate-graph ${qgraphFile} ${butlerConfig} -j 16 --register-dataset-types --update-output-chain --worker-log-dir ${work_dir} --output ${output}

