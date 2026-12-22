#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

# This script creates a signed tarball with signature in
# dev/dist/apache-arrow-rs-<version>-<rc>/
#
# You must then manually upload to ATR.
#
# See release/README.md for full release instructions
#
# Requirements:
#
# 1. gpg setup for signing and have uploaded your public
# signature to https://pgp.mit.edu/
#
# Based in part on 02-source.sh from apache/arrow

set -e

SOURCE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SOURCE_TOP_DIR="$(cd "${SOURCE_DIR}/../../" && pwd)"

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <version> <rc>"
    echo "ex. $0 4.1.0 2"
  exit
fi

version=$1
rc=$2
tag="${version}-rc${rc}"


# mac tar doesn't have --delete, so use gnutar
# e.g. brew install gtar
if command -v gtar &> /dev/null
then
    echo "using gtar (gnu)tar"
    tar=gtar
else
    tar=tar
fi

if ! commit_sha=$(git -C "${SOURCE_TOP_DIR}" rev-list --max-count=1 "${tag}"); then
    echo "Cannot continue: unknown git tag: $tag"
    exit 1
fi


release=apache-arrow-rs-${version}
distdir=${SOURCE_TOP_DIR}/dev/dist/${release}-rc${rc}
tarname=${release}.tar.gz
tarball=${distdir}/${tarname}

echo "Attempting to create ${tarball} from tag ${tag}"

# Write out the submodule commits referenced so that release verification
# can later ensure it uses the same versions of test data.
tmpdir=$(mktemp -d)
trap 'rm -r "${tmpdir}"' EXIT
git -C "${SOURCE_TOP_DIR}" ls-tree -r ${tag} \
    | awk '$2 == "commit" { print $4, $3 }' > ${tmpdir}/.gitmodules-commits

# create <tarball> containing the files in git at $tag
# the files in the tarball are prefixed with {release}
# (e.g. apache-arrow-rs-4.0.1)
mkdir -p ${distdir}
(cd "${SOURCE_TOP_DIR}" && \
     git archive --prefix ${release}/ \
         --add-file ${tmpdir}/.gitmodules-commits ${tag} \
         | gzip > ${tarball})

echo "Signing tarball and creating checksums"
gpg --armor --output ${tarball}.asc --detach-sig ${tarball}
# create signing with relative path of tarball
# so that they can be verified with a command such as
#  shasum --check apache-arrow-rs-4.1.0-rc2.tar.gz.sha512
(cd ${distdir} && shasum -a 512 ${tarname}) > ${tarball}.sha512

# TODO: we can automate upload via rsync or using atr client
#       https://releases.apache.org/docs/uploading-files
