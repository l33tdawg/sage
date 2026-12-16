#!/usr/bin/env python3
"""Verify promotion, signed candidates, and ordered production rollout before release."""

from __future__ import annotations

import argparse
import pathlib
import shutil
import sys

import native_shell_macos_production_evidence as evidence


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Verify the exact promotion receipt, signed production candidates, and all three "
            "sequential production rollout stages, then prepare private-to-public release assets."
        )
    )
    parser.add_argument("--promotion-root", required=True, type=pathlib.Path)
    parser.add_argument("--candidate-root", required=True, type=pathlib.Path)
    parser.add_argument("--rollout-root", required=True, type=pathlib.Path)
    parser.add_argument("--output", required=True, type=pathlib.Path)
    parser.add_argument("--release-tag", required=True)
    parser.add_argument("--promotion-run-id", required=True, type=int)
    parser.add_argument("--rollout-run-id", required=True, type=int)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    try:
        release_tag = evidence.validate_release_tag(args.release_tag)
        promotion_run_id = evidence.positive_int(args.promotion_run_id, "promotion run ID")
        rollout_run_id = evidence.positive_int(args.rollout_run_id, "rollout run ID")

        promotion_root = args.promotion_root.resolve()
        receipt_path = evidence.find_unique_regular(
            promotion_root,
            "promotion-verification.json",
            "promotion verification artifact",
        )
        receipt = evidence.read_json(receipt_path, "promotion verification receipt")
        receipt_info = evidence.validate_promotion_receipt(receipt, release_tag)
        receipt_sha = evidence.sha256_file(receipt_path)

        rollout_root = args.rollout_root.resolve()
        stages = evidence.load_rollout_stages(
            rollout_root,
            3,
            receipt,
            receipt_sha,
            promotion_run_id,
        )
        rollout_hashes = {
            f"{stage}.json": evidence.sha256_file(rollout_root / f"{stage}.json")
            for stage in evidence.STAGE_IDS
        }

        output = args.output.resolve()
        evidence.require(not output.exists(), f"release handoff output already exists: {output}")
        output.mkdir(parents=True)

        candidate_root = args.candidate_root.resolve()
        release_architectures = {}
        for arch in evidence.ARCHES:
            candidate = evidence.validate_candidate(candidate_root / arch, arch, receipt)
            version = receipt_info["version"]
            versioned_name = f"SAGE-v{version}-macOS-{arch}.dmg"
            stable_name = f"SAGE-macOS-{arch}.dmg"
            destination = output / f"release-assets-macos-{arch}"
            destination.mkdir()

            for name in (versioned_name, stable_name):
                target = destination / name
                shutil.copyfile(candidate["dmg_path"], target)
                actual_sha = evidence.sha256_file(target)
                evidence.require(
                    actual_sha == candidate["dmg_sha256"],
                    f"{arch}: copied DMG hash changed while preparing {name}",
                )
                (destination / f"{name}.sha256").write_text(
                    f"{actual_sha}  {name}\n"
                )
            release_architectures[arch] = {
                "dmg_sha256": candidate["dmg_sha256"],
                "shell_sha256": receipt_info["architectures"][arch]["shell_sha256"],
                "daemon_sha256": receipt_info["architectures"][arch]["daemon_sha256"],
                "helper_sha256": receipt_info["architectures"][arch]["helper_sha256"],
                "shell_ui_sha256": dict(
                    receipt_info["architectures"][arch]["shell_ui_sha256"]
                ),
                "versioned_asset": versioned_name,
                "stable_alias": stable_name,
            }

        handoff = {
            "schema": evidence.HANDOFF_SCHEMA,
            "release_tag": release_tag,
            "version": receipt_info["version"],
            "candidate_run_id": receipt_info["candidate_run_id"],
            "promotion_run_id": promotion_run_id,
            "rollout_run_id": rollout_run_id,
            "promotion_receipt_sha256": receipt_sha,
            "rollout_evidence_sha256": rollout_hashes,
            "architectures": release_architectures,
            "rollout_stages": stages,
            "verified": {
                "promotion_receipt_valid": True,
                "candidate_artifacts_match": True,
                "ordered_production_rollout_passed": True,
                "public_assets_prepared": True,
            },
            "publishes_release": False,
        }
        handoff_path = (
            output
            / "release-evidence-native-shell-production"
            / "handoff-verification.json"
        )
        evidence.write_json(handoff_path, handoff)
        print(
            f"macOS production release handoff verified for SAGE {receipt_info['version']}: "
            f"arm64 Apple Silicon signed candidate, promotion run {promotion_run_id}, "
            f"ordered rollout run {rollout_run_id}"
        )
        return 0
    except evidence.EvidenceError as error:
        print(f"macOS production release handoff rejected: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
