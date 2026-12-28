use semver::{Version, VersionReq};

#[derive(Debug, Clone, Copy)]
pub enum ClickHouseAvailableQuirks {
    ProcessesElapsed = 1,
    ProcessesCurrentDatabase = 2,
    AsynchronousMetricsTotalIndexGranularityBytesInMemoryAllocated = 3,
    TraceLogHasSymbols = 4,
    SystemReplicasUUID = 8,
    QueryLogPeakThreadsUsage = 16,
    ProcessesPeakThreadsUsage = 32,
    SystemBackgroundSchedulePool = 64,
    AdditionalTableFiltersInSubquery = 128,
    ProcessesQueryKind = 256,
    AsynchronousMetricsKeyValues = 512,
    SystemReplicasZooKeeperName = 1024,
    SystemZooKeeperName = 2048,
}

// List of quirks (that requires workaround) or new features.
const QUIRKS: [(&str, ClickHouseAvailableQuirks); 13] = [
    // https://github.com/ClickHouse/ClickHouse/pull/46047
    //
    // NOTE: I use here 22.13 because I have such version in production, which is more or less the
    // same as 23.1
    (
        ">=22.13, <23.2",
        ClickHouseAvailableQuirks::ProcessesElapsed,
    ),
    // https://github.com/ClickHouse/ClickHouse/pull/22365
    ("<21.4", ClickHouseAvailableQuirks::ProcessesCurrentDatabase),
    // https://github.com/ClickHouse/ClickHouse/pull/80861
    (
        ">=24.11, <25.6",
        ClickHouseAvailableQuirks::AsynchronousMetricsTotalIndexGranularityBytesInMemoryAllocated,
    ),
    (">=25.1", ClickHouseAvailableQuirks::TraceLogHasSymbols),
    (">=25.11", ClickHouseAvailableQuirks::SystemReplicasUUID),
    // peak_threads_usage is available in system.query_log since 23.9
    (
        ">=23.9",
        ClickHouseAvailableQuirks::QueryLogPeakThreadsUsage,
    ),
    // peak_threads_usage is available in system.processes since 25.12
    (
        ">=25.12",
        ClickHouseAvailableQuirks::ProcessesPeakThreadsUsage,
    ),
    // system.background_schedule_pool is available since 25.12
    (
        ">=25.12",
        ClickHouseAvailableQuirks::SystemBackgroundSchedulePool,
    ),
    // query_kind is available in system.processes since 23.2
    // https://github.com/ClickHouse/ClickHouse/pull/45872
    (">=23.2", ClickHouseAvailableQuirks::ProcessesQueryKind),
    // ClickHouse before 26.3 did not applied additional_table_filters to tables read from within a
    // subquery, so on such versions the initial_query_id selection is run as its own top-level
    // query first, and its result is spliced into the main query as a literal IN (...) list instead
    // of a WITH ... GLOBAL IN subquery.
    //
    // Fixed in: https://github.com/ClickHouse/ClickHouse/pull/99436
    (
        ">=26.3",
        ClickHouseAvailableQuirks::AdditionalTableFiltersInSubquery,
    ),
    // Per-CPU/interface/block-device asynchronous metrics are single rows with value=NaN and the
    // breakdown in the key_values Map since 26.8
    // https://github.com/ClickHouse/ClickHouse/pull/115333
    //
    // NOTE: ">=26.8.0" instead of ">=26.8" to include 26.8 testing builds: version_matches()
    // rejects a pre-release for a comparator with the same major.minor and omitted patch; an
    // explicit .0 patch (real releases start from .1) avoids that while still excluding 26.7.
    (
        ">=26.8.0",
        ClickHouseAvailableQuirks::AsynchronousMetricsKeyValues,
    ),
    // zookeeper_name (auxiliary ZooKeeper of the table) in system.replicas since 23.5
    (
        ">=23.5",
        ClickHouseAvailableQuirks::SystemReplicasZooKeeperName,
    ),
    // system.zookeeper can read auxiliary ZooKeepers (WHERE zookeeperName = ...) since 25.6
    (">=25.6", ClickHouseAvailableQuirks::SystemZooKeeperName),
];

pub struct ClickHouseQuirks {
    // Return more verbose version for the UI
    version_string: String,
    mask: u64,
}

// Custom matcher, that will properly handle prerelease.
// https://github.com/dtolnay/semver/issues/323#issuecomment-2432169904
fn version_matches(version: &semver::Version, req: &semver::VersionReq) -> bool {
    if req.matches(version) {
        return true;
    }

    // This custom matching logic is needed, because semver cannot compare different version with pre-release tags
    let mut version_without_pre = version.clone();
    version_without_pre.pre = "".parse().unwrap();
    for comp in &req.comparators {
        if comp.matches(version) {
            continue;
        }

        // If major & minor & patch are the same (or omitted),
        // this means there is a mismatch on the pre-release tag
        if comp.major == version.major
            && comp.minor.is_none_or(|m| m == version.minor)
            && comp.patch.is_none_or(|p| p == version.patch)
        {
            return false;
        }

        // Otherwise, compare without pre-release tags
        let mut comp_without_pre = comp.clone();
        comp_without_pre.pre = "".parse().unwrap();
        if !comp_without_pre.matches(&version_without_pre) {
            return false;
        }
    }
    true
}

impl ClickHouseQuirks {
    pub fn new(version_string: String) -> Self {
        // Version::parse() supports only x.y.z and nothing more, but we don't need anything more,
        // only .minor may include new features.
        let version_without_v = version_string.strip_prefix('v').unwrap_or(&version_string);
        let (numbers, suffix) = version_without_v
            .split_once('-')
            .unwrap_or((version_without_v, ""));
        let components = numbers.split('.').collect::<Vec<&str>>();
        let mut ver_maj_min_patch_pre = components[0..3].join(".");
        // No suffix is version() (when VERSION_DESCRIBE is not readable) or a vendor build
        // (i.e. "25.8.33.10004.altinitystable")
        if !matches!(suffix, "" | "stable" | "lts") {
            log::warn!(
                "Non-stable version detected ({}), treating as older/development version",
                version_string
            );
            ver_maj_min_patch_pre.push_str(&format!("-{}", suffix));
        }
        log::debug!("Version (maj.min.patch.pre): {}", ver_maj_min_patch_pre);

        let version = Version::parse(ver_maj_min_patch_pre.as_str())
            .unwrap_or_else(|_| panic!("Cannot parse version: {}", ver_maj_min_patch_pre));
        log::debug!("Version: {}", version);

        let mut mask: u64 = 0;
        for quirk in &QUIRKS {
            let version_requirement = VersionReq::parse(quirk.0)
                .unwrap_or_else(|_| panic!("Cannot parse version requirements for {:?}", quirk.1));
            if version_matches(&version, &version_requirement) {
                mask |= quirk.1 as u64;
                log::warn!("Apply quirk {:?}", quirk.1);
            }
        }

        return Self {
            version_string,
            mask,
        };
    }

    pub fn get_version(&self) -> String {
        return self.version_string.clone();
    }

    pub fn has(&self, quirk: ClickHouseAvailableQuirks) -> bool {
        return (self.mask & quirk as u64) != 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_stable_version() {
        let quirks = ClickHouseQuirks::new("25.11.1.1-stable".to_string());
        assert_eq!(quirks.get_version(), "25.11.1.1-stable");
        assert!(quirks.has(ClickHouseAvailableQuirks::SystemReplicasUUID));
        assert!(!quirks.has(ClickHouseAvailableQuirks::ProcessesPeakThreadsUsage));
        assert!(quirks.has(ClickHouseAvailableQuirks::TraceLogHasSymbols));
        assert!(quirks.has(ClickHouseAvailableQuirks::ProcessesQueryKind));

        let quirks = ClickHouseQuirks::new("23.1.1.1-stable".to_string());
        assert!(!quirks.has(ClickHouseAvailableQuirks::ProcessesQueryKind));
    }

    #[test]
    fn test_testing_version() {
        let quirks = ClickHouseQuirks::new("25.11.1.1-testing".to_string());
        assert_eq!(quirks.get_version(), "25.11.1.1-testing");
        assert!(!quirks.has(ClickHouseAvailableQuirks::SystemReplicasUUID));
        assert!(!quirks.has(ClickHouseAvailableQuirks::ProcessesPeakThreadsUsage));
    }

    #[test]
    fn test_next_testing_prerelease_version() {
        let quirks = ClickHouseQuirks::new("25.12.1.1-testing".to_string());
        assert_eq!(quirks.get_version(), "25.12.1.1-testing");
        assert!(quirks.has(ClickHouseAvailableQuirks::SystemReplicasUUID));
        assert!(!quirks.has(ClickHouseAvailableQuirks::ProcessesPeakThreadsUsage));
    }

    #[test]
    fn test_bare_version_from_version_function() {
        // SELECT version() returns "26.8.1.1" without a -stable/-testing suffix
        let quirks = ClickHouseQuirks::new("26.8.1.1".to_string());
        assert!(quirks.has(ClickHouseAvailableQuirks::AsynchronousMetricsKeyValues));

        let quirks = ClickHouseQuirks::new("26.7.3.10".to_string());
        assert!(!quirks.has(ClickHouseAvailableQuirks::AsynchronousMetricsKeyValues));
    }

    #[test]
    fn test_release_suffixes() {
        use ClickHouseAvailableQuirks::*;

        // (version, quirk that depends on this major.minor, is it applied)
        let set = [
            // The version that introduces a feature has it
            ("v23.9.1.1-stable", QueryLogPeakThreadsUsage, true),
            ("v26.3.87.1-lts", AdditionalTableFiltersInSubquery, true),
            ("v26.8.80.1-lts", AsynchronousMetricsKeyValues, true),
            ("v25.12.13.1-stable", SystemBackgroundSchedulePool, true),
            ("v25.12.13.1-stable", ProcessesPeakThreadsUsage, true),
            // SELECT version()
            ("26.3.87.1", AdditionalTableFiltersInSubquery, true),
            ("25.11.10.1", SystemReplicasUUID, true),
            // Vendor builds
            (
                "v26.3.77.20001.altinityantalya",
                AdditionalTableFiltersInSubquery,
                true,
            ),
            // --server-version with only three components
            ("25.11.1-stable", SystemReplicasUUID, true),
            // The version before it does not
            ("v23.8.17.1-lts", QueryLogPeakThreadsUsage, false),
            ("v25.11.10.1-stable", ProcessesPeakThreadsUsage, false),
            ("v25.8.34.1-lts", SystemReplicasUUID, false),
            (
                "v25.8.33.10004.altinitystable",
                AdditionalTableFiltersInSubquery,
                false,
            ),
            // Development builds may lack the feature
            ("v26.3.1.1-testing", AdditionalTableFiltersInSubquery, false),
            ("v26.8.1.1-testing", AsynchronousMetricsKeyValues, true),
            // The version that fixes a bug no longer needs the workaround
            ("v23.1.1.1-stable", ProcessesElapsed, true),
            ("23.2.1.1", ProcessesElapsed, false),
        ];

        for (version, quirk, applied) in set {
            assert_eq!(
                ClickHouseQuirks::new(version.to_string()).has(quirk),
                applied,
                "{:?} for {}",
                quirk,
                version
            );
        }
    }

    #[test]
    fn test_version_with_v_prefix() {
        let quirks = ClickHouseQuirks::new("v25.11.1.1-stable".to_string());
        assert_eq!(quirks.get_version(), "v25.11.1.1-stable");
        assert!(quirks.has(ClickHouseAvailableQuirks::SystemReplicasUUID));
    }

    // Here are the tests only for version_matches(), in other aspects we are relying on semver tests
}
