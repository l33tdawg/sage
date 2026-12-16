#!/usr/bin/env python3
"""Record one ordered production rollout stage for a verified macOS candidate."""

from __future__ import annotations

import argparse
import datetime as dt
import pathlib
import sys

import native_shell_macos_production_evidence as evidence


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Record a passed production rollout stage bound to the exact promotion receipt. "
            "Stages must be recorded in order: stage-1, then stage-2, then stage-3."
        )
    )
    parser.add_argument("--promotion-root", required=True, type=pathlib.Path)
    parser.add_argument("--previous-root", type=pathlib.Path)
    parser.add_argument("--output", required=True, type=pathlib.Path)
    parser.add_argument("--release-tag", required=True)
    parser.add_argument("--promotion-run-id", required=True, type=int)
    parser.add_argument("--stage", required=True, choices=evidence.STAGE_IDS)
    parser.add_argument("--architecture", required=True, choices=evidence.ARCHES)
    parser.add_argument("--operator", required=True)
    parser.add_argument("--os-version", required=True)
    parser.add_argument("--os-build", required=True)
    parser.add_argument("--hardware", required=True)
    parser.add_argument("--summary", required=True)
    parser.add_argument("--recorded-at")
    for check in evidence.STAGE_CHECKS:
        parser.add_argument(f"--{check.replace('_', '-')}", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    try:
        release_tag = evidence.validate_release_tag(args.release_tag)
        promotion_run_id = evidence.positive_int(args.promotion_run_id, "promotion run ID")
        order = evidence.STAGE_IDS.index(args.stage) + 1

        promotion_root = args.promotion_root.resolve()
        receipt_path = evidence.find_unique_regular(
            promotion_root,
            "promotion-verification.json",
            "promotion verification artifact",
        )
        receipt = evidence.read_json(receipt_path, "promotion verification receipt")
        receipt_info = evidence.validate_promotion_receipt(receipt, release_tag)
        receipt_sha = evidence.sha256_file(receipt_path)

        if order == 1:
            evidence.require(
                args.previous_root is None,
                "stage-1 must not provide a previous rollout stage",
            )
            previous_stages = []
        else:
            evidence.require(
                args.previous_root is not None,
                f"{args.stage} requires the previous rollout artifact",
            )
            previous_stages = evidence.load_rollout_stages(
                args.previous_root.resolve(),
                order - 1,
                receipt,
                receipt_sha,
                promotion_run_id,
            )

        checks = {check: bool(getattr(args, check)) for check in evidence.STAGE_CHECKS}
        for check in evidence.STAGE_CHECKS:
            evidence.require(checks[check], f"rollout check did not pass: {check}")

        operator = evidence.single_line_text(args.operator, "operator", max_length=120)
        host = {
            "os_version": evidence.single_line_text(args.os_version, "os-version", max_length=80),
            "os_build": evidence.single_line_text(args.os_build, "os-build", max_length=80),
            "hardware": evidence.single_line_text(args.hardware, "hardware", max_length=160),
        }
        summary = evidence.single_line_text(args.summary, "summary", max_length=500)

        if args.recorded_at:
            recorded_at = args.recorded_at
            parsed_recorded_at = evidence.parse_timestamp(recorded_at, "recorded-at")
        else:
            parsed_recorded_at = dt.datetime.now(dt.timezone.utc)
            recorded_at = parsed_recorded_at.isoformat().replace("+00:00", "Z")
        if previous_stages:
            previous_recorded_at = evidence.parse_timestamp(
                previous_stages[-1]["recorded_at"],
                "previous stage recorded_at",
            )
            evidence.require(
                parsed_recorded_at > previous_recorded_at,
                "rollout stages must be recorded in strict sequential order",
            )

        architecture_record = receipt_info["architectures"][args.architecture]
        stage_document = {
            "schema": evidence.ROLLOUT_STAGE_SCHEMA,
            "release_tag": release_tag,
            "version": receipt_info["version"],
            "candidate_run_id": receipt_info["candidate_run_id"],
            "promotion_run_id": promotion_run_id,
            "promotion_receipt_sha256": receipt_sha,
            "stage": args.stage,
            "order": order,
            "architecture": args.architecture,
            "operator": operator,
            "recorded_at": recorded_at,
            "host": host,
            "candidate": {
                "dmg_sha256": architecture_record["dmg_sha256"],
                "shell_sha256": architecture_record["shell_sha256"],
                "daemon_sha256": architecture_record["daemon_sha256"],
                "helper_sha256": architecture_record["helper_sha256"],
                "shell_ui_sha256": dict(architecture_record["shell_ui_sha256"]),
            },
            "checks": checks,
            "summary": summary,
        }

        output = args.output.resolve()
        evidence.require(not output.exists(), f"rollout output already exists: {output}")
        output.mkdir(parents=True)
        for previous in previous_stages:
            name = f"{previous['stage']}.json"
            source = args.previous_root.resolve() / name
            (output / name).write_bytes(source.read_bytes())
        evidence.write_json(output / f"{args.stage}.json", stage_document)

        recorded = evidence.load_rollout_stages(
            output,
            order,
            receipt,
            receipt_sha,
            promotion_run_id,
        )
        evidence.require(recorded[-1]["stage"] == args.stage, "recorded rollout stage mismatch")
        print(
            f"recorded {args.stage} for SAGE {receipt_info['version']} "
            f"architecture={args.architecture} candidate_run_id={receipt_info['candidate_run_id']}"
        )
        return 0
    except evidence.EvidenceError as error:
        print(f"macOS production rollout evidence rejected: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
