use anyhow::{Context, Result};
use coordinator_client::CoordinatorClient;
use proto::coordinator::*;
use server::{Node, Settings};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;

#[tokio::test]
async fn grpc_keeps_revisions_and_stream_order_and_replicates_member_endpoints() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(15), exercise()).await?
}

async fn exercise() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let first = TcpListener::bind("127.0.0.1:0").await?;
    let second = TcpListener::bind("127.0.0.1:0").await?;
    let first_addr = first.local_addr()?.to_string();
    let second_addr = second.local_addr()?.to_string();
    let seeds = BTreeMap::from([(1, first_addr.clone())]);
    let settings = |id| Settings {
        id,
        members: seeds.clone(),
        dir: dir.path().join(id.to_string()),
        election: 300,
        heartbeat: 50,
    };
    let leader = Node::open(settings(1))?;
    let learner = Node::open(settings(2))?;
    let one = tokio::spawn(leader.clone().serve(first, std::future::pending()));
    let two = tokio::spawn(learner.clone().serve(second, std::future::pending()));
    leader.tick(500).await;
    let mut client = CoordinatorClient::connect(format!("http://{first_addr}")).await?;
    let mut remote = CoordinatorClient::connect(format!("http://{second_addr}")).await?;

    for value in [1, 2] {
        client
            .put(PutRequest {
                key: b"k".to_vec(),
                value: vec![value],
                ..Default::default()
            })
            .await?;
    }
    let result = client
        .range(RangeRequest {
            key: b"k".to_vec(),
            revision: 1,
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(result.header.context("missing range header")?.revision, 1);
    assert_eq!(result.kvs[0].value, [1]);

    let (tx, input) = mpsc::channel(4);
    tx.send(WatchRequest {
        requnion: Some(watch_request::Requnion::Createreq(WatchCreateRequest {
            key: b"k".to_vec(),
            startrev: 1,
            prevkv: true,
            ..Default::default()
        })),
    })
    .await?;
    let mut watch = client.watch(ReceiverStream::new(input)).await?.into_inner();
    let created = watch.message().await?.context("missing created response")?;
    assert!(created.created);
    for rev in [1, 2] {
        let batch = watch.message().await?.context("missing watch replay")?;
        assert_eq!(batch.watchid, created.watchid);
        assert_eq!(batch.header.context("missing watch header")?.revision, rev);
        assert_eq!(batch.events.len(), 1);
    }
    client
        .put(PutRequest {
            key: b"k".to_vec(),
            value: vec![3],
            ..Default::default()
        })
        .await?;
    let live = watch.message().await?.context("missing live batch")?;
    assert_eq!(live.header.context("missing live header")?.revision, 3);
    tx.send(WatchRequest {
        requnion: Some(watch_request::Requnion::Cancelreq(WatchCancelRequest {
            watchid: created.watchid,
        })),
    })
    .await?;
    assert!(
        watch
            .message()
            .await?
            .context("missing cancel response")?
            .canceled
    );

    let member = Member {
        id: 2,
        name: String::new(),
        peerurls: vec![second_addr],
    };
    assert_eq!(
        remote
            .member_add(MemberAddRequest {
                member: Some(Member {
                    id: 3,
                    ..member.clone()
                })
            })
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    leader.snapshot(1).await;
    let added = client
        .member_add(MemberAddRequest {
            member: Some(member),
        })
        .await?
        .into_inner();
    assert_eq!(
        added
            .members
            .iter()
            .map(|member| member.id)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    let removed = client
        .member_remove(MemberRemoveRequest { id: 1 })
        .await?
        .into_inner();
    assert_eq!(
        removed
            .members
            .iter()
            .map(|member| member.id)
            .collect::<Vec<_>>(),
        [2]
    );
    assert_eq!(
        removed
            .header
            .context("missing membership header")?
            .revision,
        3
    );
    learner.tick(1_000).await;
    let members = remote.member_list(MemberListRequest {}).await?.into_inner();
    assert_eq!(
        members
            .members
            .iter()
            .map(|member| member.id)
            .collect::<Vec<_>>(),
        [2]
    );
    let range = remote
        .range(RangeRequest {
            key: b"k".to_vec(),
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(range.kvs[0].value, [3]);
    one.abort();
    two.abort();
    Ok(())
}
