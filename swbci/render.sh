#!/bin/bash
set -e; helm version --short; cd seaweed-block; helm template sw-block charts/seaweed-block -n kube-system -f ../swbci/values-zs.yaml > /tmp/r.yaml
grep -nE -- '--(launcher-write-through|launcher-replication-ack|iscsi-portal-listen|expected-slots)|image: |free_bytes|data_addr|replicas: ' /tmp/r.yaml
grep -A12 'name: sw-block-csi-node' /tmp/r.yaml | head -14
