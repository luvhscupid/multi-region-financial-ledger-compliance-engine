#!/bin/sh
# LocalStack runs this each time it starts. It keeps nothing across a restart.
awslocal s3 mb s3://receipts
