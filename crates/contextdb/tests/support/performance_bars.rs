//! Shared by `operation_counts/performance_bars.rs` and `limits/performance_bars.rs`.

use crate::support;
use contextdb::{Database, Value, params};

pub fn consumer(db: &Database) {
    let schema = include_str!("../fixtures/consumer_schema.sql")
        .split("-- Second texts")
        .next()
        .unwrap();
    for sql in schema.lines().filter(|s| s.starts_with("CREATE ")) {
        support::run(db, sql);
    }
    let tx = db.transaction().unwrap();
    let p = params! {"c" => support::context(1), "g" => support::context(2), "t" => Value::TxId(tx.id())};
    for sql in [
        "INSERT INTO contexts(id,name,created_at) VALUES($c,'context',$t)",
        "INSERT INTO embedding_spaces(embedding_space_id,dimension,metric,created_at) VALUES('space',768,'cosine',$t)",
        "INSERT INTO event_search_generations(id,context_id,interpretation_snapshot,interpretation_snapshot_sha256,event_count,ordered_source_set_sha256,renderer_id,renderer_version,renderer_profile,embedding_space_id,encoding_profile,state,started_at,last_attempt_token) VALUES($g,$c,'{}','',0,'','r','1','{}','space','e','active',$t,$g)",
    ] {
        tx.execute(sql, &p).unwrap();
    }
    tx.commit().unwrap();
}

pub fn passage(tx: &contextdb::Transaction<'_>, id: i64) -> contextdb::QueryResult {
    tx.execute("INSERT INTO event_search_passages(id,context_id,generation_id,connector_id,session_ref,source_instance_ref,passage_ordinal,first_event_sequence,last_event_sequence,rendered_text,content_sha256,vector_text,dimension,is_current,is_searchable,created_at) VALUES($id,$c,$g,'c','s','s',$n,$n,$n,$body,'hash',$v,768,true,true,$t)",
        &params! {"id" => support::context(id as u128 + 100), "c" => support::context(1), "g" => support::context(2), "n" => id, "body" => support::letters(id % 1000, 512), "v" => support::vector(id % 1000,768), "t" => Value::TxId(tx.id())}).unwrap()
}
