//! Cross-check both replica iterators and the plan on one topology snapshot.

use super::*;
use crate::cluster::{ClusterState, NodeConfig};
use crate::policies::load_balancing::{DefaultPolicy, Plan, RoutingInfo};

fn nts(eu: usize, us: usize) -> Strategy {
    Strategy::NetworkTopologyStrategy {
        datacenter_repfactors: HashMap::from([
            ("eu".to_owned(), eu),
            ("us".to_owned(), us),
            ("missing".to_owned(), 1),
        ]),
    }
}

fn ordered(locator: &ReplicaLocator, token: i64, strategy: &Strategy) -> Vec<u16> {
    let make = || locator.replicas_for_token(Token::new(token), strategy, None, TABLE_INVALID);
    let sorted = |v: &[u16]| {
        let mut ids = v.to_vec();
        ids.sort_unstable();
        ids
    };
    let expected = make()
        .into_iter()
        .map(|(n, _)| n.address.port())
        .collect::<Vec<_>>();
    let mut iter = make().into_replicas_ordered().into_iter();
    let mut result = Vec::new();
    while let Some((node, shard)) = iter.next() {
        assert_eq!(shard, 0); // No shard counts in the synthetic metadata.
        result.push(node.address.port());
        let (lo, hi) = iter.size_hint();
        assert!(lo + result.len() <= expected.len());
        assert!(hi.is_none_or(|limit| limit >= expected.len() - result.len()));
    }
    assert!(iter.next().is_none());
    assert_eq!(sorted(&result), sorted(&expected));
    assert_eq!(result.len(), make().len());
    result
}

#[tokio::test]
async fn ordered_primary_skips_zero_replication_factors() {
    setup_tracing();
    let locator = create_locator(&mock_metadata_for_token_aware_tests());
    assert_eq!(ordered(&locator, 50, &nts(0, 2)), [E, F]);
    assert_eq!(ordered(&locator, 150, &nts(2, 0)), [A, G]);
    assert!(ordered(&locator, 50, &nts(0, 0)).is_empty());
}

#[tokio::test]
async fn size_hints_survive_large_requested_replication() {
    setup_tracing();
    let locator = create_locator(&mock_metadata_for_token_aware_tests());
    let strategy = nts(usize::MAX, usize::MAX);
    let replicas = || locator.replicas_for_token(Token::new(50), &strategy, None, TABLE_INVALID);
    assert_eq!(replicas().len(), 7);
    let (lo, hi) = replicas().into_iter().size_hint();
    assert!(lo <= 7 && hi.is_none_or(|limit| limit >= 7));
    assert_eq!(ordered(&locator, 50, &strategy), [A, B, E, F, C, D, G]);
}

#[tokio::test]
async fn equal_endpoint_wrap_and_rack_budget_match_with_or_without_precomputation() {
    setup_tracing();
    let metadata = mock_metadata_for_token_aware_tests();
    let cached = create_locator(&metadata);
    let uncached = ReplicaLocator::new(
        create_ring(&metadata),
        std::iter::empty(),
        TabletsInfo::new(),
    );
    for locator in [&cached, &uncached] {
        // A and B share a rack. RF=2 skips B. RF=3 can use it immediately.
        for token in [50, 901, i64::MIN + 1, i64::MAX] {
            assert_eq!(ordered(locator, token, &nts(2, 2)), [A, E, F, G]);
            assert_eq!(ordered(locator, token, &nts(3, 3)), [A, B, E, F, D, G]);
            assert_eq!(
                ordered(
                    locator,
                    token,
                    &Strategy::SimpleStrategy {
                        replication_factor: 2
                    }
                ),
                [A, B]
            );
        }
        assert_eq!(ordered(locator, 51, &nts(2, 2)), [B, E, F, G]);
        assert_eq!(ordered(locator, 900, &nts(2, 2)), [B, E, F, G]);
        // C owns both 650 and 700. Only the next distinct host counts.
        let simple = Strategy::SimpleStrategy {
            replication_factor: 2,
        };
        assert_eq!(ordered(locator, 650, &simple), [C, E]);
    }
}

async fn connected_state(metadata: Metadata) -> ClusterState {
    let (connectivity_events_sender, _) = tokio::sync::mpsc::unbounded_channel();
    let config = NodeConfig {
        connection_config: Default::default(),
        pool_config: Default::default(),
        used_keyspace: None,
        connectivity_events_sender,
        metrics: Default::default(),
    };
    let state = ClusterState::new(metadata, &config, None).await.unwrap();
    for node in state.get_nodes_info() {
        node.use_enabled_as_connected();
    }
    state
}

#[tokio::test]
async fn tablet_update_replaces_both_touching_ranges_and_leaves_gaps() {
    setup_tracing();
    let state = connected_state(mock_metadata_for_token_aware_tests()).await;
    let tablet = |first, last, port, shard| {
        let host = state
            .get_nodes_info()
            .iter()
            .find(|node| node.address.port() == port)
            .unwrap();
        (
            Arc::new(TABLE_NTS_RF_2.clone()),
            RawTablet::new_for_test(first, last, vec![(host.host_id, shard)], Some(last)),
        )
    };
    let before = state
        .with_updated_tablets(vec![
            tablet(100, 199, A, 1),
            tablet(200, 299, E, 2),
            tablet(300, 399, B, 3),
        ])
        .unwrap();
    let after = before
        .with_updated_tablets(vec![tablet(199, 200, G, 4)])
        .unwrap();
    let endpoints = |snapshot: &ClusterState, token| {
        snapshot
            .try_get_token_endpoints(KEYSPACE_NTS_RF_2, "table", Token::new(token))
            .unwrap()
            .into_iter()
            .map(|(node, shard)| (node.address.port(), shard))
            .collect::<Vec<_>>()
    };

    // Readers holding the earlier snapshot still see the original mappings.
    for token in [198, 199, 200, 201] {
        let old = if token < 200 { (A, 1) } else { (E, 2) };
        assert_eq!(endpoints(&before, token), [old]);
    }
    for token in [199, 200] {
        assert_eq!(endpoints(&after, token), [(G, 4)]);
    }
    assert_eq!(endpoints(&after, 300), [(B, 3)]);

    let local = DefaultPolicy::builder()
        .prefer_datacenter("eu".into())
        .build();
    for token in [198, 201] {
        assert!(endpoints(&after, token).is_empty());
        assert!(
            after
                .replica_locator()
                .tablet_version_for_token(TABLE_NTS_RF_2, Token::new(token))
                .is_none()
        );
        let info = RoutingInfo {
            token: Some(Token::new(token)),
            table: Some(TABLE_NTS_RF_2),
            ..RoutingInfo::default()
        };
        let mut fallback = Plan::new(local.as_ref(), &info, &after)
            .map(|(node, shard)| (node.address.port(), shard))
            .collect::<Vec<_>>();
        fallback.sort_unstable();
        assert_eq!(fallback, [(A, 0), (B, 0), (C, 0), (G, 0)]);
    }
}

#[tokio::test]
async fn local_plan_preserves_tablet_shards_and_exhausts_without_eligible_hosts() {
    setup_tracing();
    let state = connected_state(mock_metadata_for_token_aware_tests()).await;
    let id = |port| {
        state
            .get_nodes_info()
            .iter()
            .find(|node| node.address.port() == port)
            .unwrap()
            .host_id
    };
    let state = state
        .with_updated_tablets(vec![(
            Arc::new(TABLE_NTS_RF_2.clone()),
            RawTablet::new_for_test(
                50,
                50,
                vec![(id(E), 2), (id(A), 3), (id(A), 7), (id(G), 1)],
                Some(1),
            ),
        )])
        .unwrap();
    let local = DefaultPolicy::builder()
        .prefer_datacenter_and_rack("eu".into(), "r2".into())
        .build();
    for token in [Some(Token::new(50)), Some(Token::new(51)), None] {
        let info = RoutingInfo {
            token,
            table: Some(TABLE_NTS_RF_2),
            is_confirmed_lwt: true,
            ..RoutingInfo::default()
        };
        let mut plan = Plan::new(local.as_ref(), &info, &state);
        let targets = plan
            .by_ref()
            .map(|(n, shard)| (n.address.port(), shard))
            .collect::<Vec<_>>();
        assert!(plan.next().is_none());
        assert_eq!(targets[0].0, G);
        if token == Some(Token::new(50)) {
            assert_eq!(&targets[..3], &[(G, 1), (A, 3), (A, 7)]);
            assert_eq!(targets.len(), 5);
        } else {
            assert_eq!(targets.len(), 4);
            assert!(targets.iter().all(|(_, shard)| *shard == 0));
        }
        let hosts = targets.iter().map(|(n, _)| *n).collect::<BTreeSet<_>>();
        assert_eq!(hosts, BTreeSet::from([A, B, C, G]));
        let missing = DefaultPolicy::builder()
            .prefer_datacenter("missing".into())
            .build();
        let mut empty = Plan::new(missing.as_ref(), &info, &state);
        assert!(empty.next().is_none());
        assert!(empty.next().is_none());
    }
}

#[tokio::test]
async fn tied_endpoints_keep_the_same_primary_in_both_rings() {
    setup_tracing();
    let mut metadata = mock_metadata_for_token_aware_tests();
    metadata.peers[1].tokens[0] = Token::new(50);
    let locator = create_locator(&metadata);
    for token in [49, 50] {
        assert_eq!(ordered(&locator, token, &nts(2, 2)), [A, E, F, G]);
    }
}

#[tokio::test]
async fn composite_token_selects_a_local_replica_on_the_snapshot() {
    use crate::frame::response::result::{ColumnType, NativeType};
    use crate::routing::partitioner::{PartitionerName, calculate_token_for_partition_key};
    use crate::serialize::row::SerializedValues;

    setup_tracing();
    // The first endpoint is the exact Murmur3 hash of (-17, [0x81; 8]).
    // Inverting the components makes the last B vnode the first owner.
    let mut metadata = mock_metadata_for_token_aware_tests();
    let endpoint = -4_364_077_770_776_998_647_i64;
    for (peer, token) in metadata.peers.iter_mut().zip([endpoint, 1, 4, 5, 2, 3, 6]) {
        peer.tokens = vec![Token::new(token)];
    }
    metadata.peers[1].tokens.push(Token::new(i64::MAX));
    let state = connected_state(metadata).await;
    let local = DefaultPolicy::builder()
        .prefer_datacenter("eu".into())
        .build();
    for (reversed, hash, replicas) in [
        (false, endpoint, [A, E, F, G]),
        (true, 8_115_108_661_632_856_378, [B, E, F, G]),
    ] {
        let mut values = SerializedValues::new();
        let blob = vec![0x81_u8; 8];
        if reversed {
            values
                .add_value(&blob, &ColumnType::Native(NativeType::Blob))
                .unwrap();
        }
        values
            .add_value(&-17_i32, &ColumnType::Native(NativeType::Int))
            .unwrap();
        if !reversed {
            values
                .add_value(&blob, &ColumnType::Native(NativeType::Blob))
                .unwrap();
        }
        let token = calculate_token_for_partition_key(&values, &PartitionerName::Murmur3).unwrap();
        assert_eq!(token.value(), hash);
        assert_eq!(ordered(state.replica_locator(), hash, &nts(2, 2)), replicas);
        let info = RoutingInfo {
            token: Some(token),
            table: Some(TABLE_NTS_RF_2),
            is_confirmed_lwt: true,
            ..RoutingInfo::default()
        };
        let mut plan = Plan::new(local.as_ref(), &info, &state);
        let hosts = plan
            .by_ref()
            .map(|(node, _)| node.address.port())
            .collect::<Vec<_>>();
        assert_eq!(hosts.len(), 4);
        assert_eq!(&hosts[..2], &[replicas[0], G]);
        assert_eq!(
            hosts.into_iter().collect::<BTreeSet<_>>(),
            BTreeSet::from([A, B, C, G])
        );
        assert!(plan.next().is_none());
    }
}
