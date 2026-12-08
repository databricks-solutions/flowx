# flowx Changelog

All notable changes to flowx will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Changed
- **Breaking:** `package` now refuses an Airflow report that still has gaps unless every reviewable gap was accepted or declined through `resolve-agentic`, or the caller passes `--allow-unresolved-gaps` (`allow_unresolved_gaps=true` through MCP). A `verified_with_gaps` report used to package with no flag.

## [0.1.0]

### Added
- Initial release of the flowx library
