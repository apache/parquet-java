#!/bin/bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

[[ -n "${_VERSION_LOADED:-}" ]] && return 0 2>/dev/null || true
_VERSION_LOADED=1

LIBS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

source "$LIBS_DIR/_constants.sh"
source "$LIBS_DIR/_exec.sh"

function validate_and_extract_version {
  local version="$1"
  if [[ ! ${version} =~ ^${VERSION_REGEX}$ ]]; then
    return 1
  fi
  major="${BASH_REMATCH[1]}"
  minor="${BASH_REMATCH[2]}"
  patch="${BASH_REMATCH[3]}"
  version_without_rc="${major}.${minor}.${patch}"
  return 0
}

function validate_and_extract_branch_version {
  local branch="$1"
  if [[ ! ${branch} =~ ${BRANCH_VERSION_REGEX} ]]; then
    return 1
  fi
  major="${BASH_REMATCH[1]}"
  minor="${BASH_REMATCH[2]}"
  return 0
}

function _filter_rc_tags {
  local version_without_rc="$1"
  local exact_pattern="^${TAG_PREFIX}${version_without_rc}-rc[0-9]+$"
  git tag -l "${TAG_PREFIX}${version_without_rc}-rc*" | grep -E "${exact_pattern}"
}

function find_next_rc_number {
  local version_without_rc="$1"
  local existing_tags
  existing_tags=$(_filter_rc_tags "${version_without_rc}" || true)

  if [[ -z "${existing_tags}" ]]; then
    rc_number=0
  else
    local highest_rc
    highest_rc=$(echo "${existing_tags}" | sed "s/${TAG_PREFIX}${version_without_rc}-rc//" | sort -n | tail -1)
    rc_number=$((highest_rc + 1))
  fi
  return 0
}

function find_latest_rc_number {
  local version_without_rc="$1"
  local existing_tags
  existing_tags=$(_filter_rc_tags "${version_without_rc}" || true)

  if [[ -z "${existing_tags}" ]]; then
    print_error "No RC tags found for version ${version_without_rc}"
    return 1
  fi

  latest_rc_number=$(echo "${existing_tags}" | sed "s/${TAG_PREFIX}${version_without_rc}-rc//" | sort -n | tail -1)
  return 0
}

# Sets base_release and base_release_tag: the earlier release that the GitHub
# release notes are generated against.
# Usage: resolve_base_release <version> [override-version]
# A new minor release X.Y.0 uses X.(Y-1).0 and a patch release X.Y.Z uses
# X.Y.(Z-1). The POM's previous.version is not used: it can name a release on
# another branch, which is not an ancestor of this release.
function resolve_base_release {
  local version="$1"
  local override="${2:-}"

  if [[ ! "${version}" =~ ^${VERSION_REGEX}$ ]]; then
    print_error "Invalid version '${version}'. Expected: X.Y.Z"
    return 1
  fi

  if [[ -n "${override}" ]]; then
    if ! [[ "${override}" =~ ^${VERSION_REGEX}$ ]]; then
      print_error "Invalid base release '${override}'. Expected: X.Y.Z"
      return 1
    fi
    base_release="${override}"
  else
    local v_major v_minor v_patch
    IFS=. read -r v_major v_minor v_patch <<< "${version}"
    if [[ "${v_patch}" -gt 0 ]]; then
      base_release="${v_major}.${v_minor}.$(( v_patch - 1 ))"
    elif [[ "${v_minor}" -gt 0 ]]; then
      base_release="${v_major}.$(( v_minor - 1 )).0"
    else
      print_error "Cannot derive the base release for ${version}. Pass --base-release."
      return 1
    fi
  fi
  base_release_tag="${TAG_PREFIX}${base_release}"

  if ! git show-ref --verify --quiet "refs/tags/${base_release_tag}"; then
    print_error "Base release tag ${base_release_tag} does not exist. Pass --base-release."
    return 1
  fi
  return 0
}

function set_pom_version {
  local version="$1"
  exec_process ./mvnw versions:set -DnewVersion="${version}" -DgenerateBackupPoms=false --batch-mode -q
}

function get_current_pom_version {
  ./mvnw help:evaluate -Dexpression=project.version -q -DforceStdout 2>/dev/null
}

# Only the root POM declares <scm>; every module inherits its tag.
function set_pom_scm_tag {
  local tag="$1"
  exec_process ./mvnw -pl . versions:set-scm-tag -DnewTag="${tag}" -DgenerateBackupPoms=false --batch-mode -q
}

function get_current_pom_scm_tag {
  ./mvnw -pl . help:evaluate -Dexpression=project.scm.tag -q -DforceStdout 2>/dev/null
}
