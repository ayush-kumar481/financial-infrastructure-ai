import test, { after, before } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { Queue } from "bullmq";
import { Redis } from "ioredis";
import { testPool } from "../config/testDatabase.js";
import { testRedisUrl } from "../config/testRedis.js";
import { app } from "../server.js";
import { postJournalTransaction } from "../modules/ledger/ledger.service.js";
import { relayOutboxBatch } from "./outboxRelay.js";
import { processFinancialEvent, recoverDatabaseBackedJobs } from "./eventConsumer.js";
import { encryptWebhookSecret } from "../utils/webhookSecrets.js";

const runId=randomUUID();
const sourceNumber=`OS${runId.replaceAll("-","").slice(0,12)}`;
const destinationNumber=`OD${runId.replaceAll("-","").slice(0,12)}`;
const sourceAccountId=randomUUID(), destinationAccountId=randomUUID();
const sourceLedgerId=randomUUID(), destinationLedgerId=randomUUID(), platformLedgerId=randomUUID();
const seedJournalId=randomUUID(), seedReference=`OUTBOX-SEED-${runId}`;
const keyPrefix=`outbox-it-${runId}-`;
const endpointId=randomUUID();
const eventQueueName=`financial-events-it-${runId}`;
const deliveryQueueName=`webhook-deliveries-it-${runId}`;
const redis=new Redis(testRedisUrl,{maxRetriesPerRequest:null});
const eventQueue=new Queue(eventQueueName,{connection:redis});
const deliveryQueue=new Queue(deliveryQueueName,{connection:redis});
let server:ReturnType<typeof app.listen>;
let baseUrl:string;

async function createTransfer(label:string) {
  const key=`${keyPrefix}${label}`;
  const correlationId=randomUUID();
  const response=await fetch(`${baseUrl}/api/v1/transfers`,{method:"POST",headers:{authorization:`Bearer ${process.env.API_OPERATOR_TOKEN}`,"x-request-id":correlationId,"content-type":"application/json","idempotency-key":key},body:JSON.stringify({sourceAccountNumber:sourceNumber,destinationAccountNumber:destinationNumber,amountMinor:"1000",currency:"INR"})});
  const body=await response.json() as {data?:{id:string};message?:string};
  assert.equal(response.status,201,JSON.stringify(body));
  const event=await testPool.query<{id:string;event_type:string;correlation_id:string|null}>(`SELECT id,event_type,correlation_id FROM outbox_events WHERE aggregate_id=$1`,[body.data!.id]);
  assert.equal(event.rowCount,1);
  assert.equal(event.rows[0]!.correlation_id,correlationId);
  return {transactionId:body.data!.id,eventId:event.rows[0]!.id,eventType:event.rows[0]!.event_type,correlationId};
}

async function outboxState(eventId:string) {
  const result=await testPool.query<{published_at:Date|null;locked_until:Date|null;attempts:number;last_error:string|null;available_at:Date}>(`SELECT published_at,locked_until,attempts,last_error,available_at FROM outbox_events WHERE id=$1`,[eventId]);
  assert.equal(result.rowCount,1); return result.rows[0]!;
}

before(async()=>{
  await testPool.query(`INSERT INTO accounts(id,account_number,owner_name,currency,status) VALUES
    ($1,$2,'Outbox test source','INR','active'),($3,$4,'Outbox test destination','INR','active')`,[sourceAccountId,sourceNumber,destinationAccountId,destinationNumber]);
  await testPool.query(`INSERT INTO ledger_accounts(id,account_id,account_name,account_type,currency) VALUES
    ($1,$2,'Outbox source','CUSTOMER','INR'),($3,$4,'Outbox destination','CUSTOMER','INR'),($5,NULL,'Outbox clearing','FEE','INR')`,[sourceLedgerId,sourceAccountId,destinationLedgerId,destinationAccountId,platformLedgerId]);
  await testPool.query(`INSERT INTO journal_transactions(id,reference,description,currency) VALUES($1,$2,'Outbox integration opening funds','INR')`,[seedJournalId,seedReference]);
  await testPool.query(`INSERT INTO ledger_entries(journal_transaction_id,ledger_account_id,entry_type,amount_minor) VALUES($1,$2,'CREDIT','100000000'),($1,$3,'DEBIT','100000000')`,[seedJournalId,sourceLedgerId,platformLedgerId]);
  await postJournalTransaction(seedJournalId,testPool);
  await testPool.query(`INSERT INTO webhook_endpoints(id,url,secret_ciphertext,active) VALUES($1,'http://127.0.0.1:39999/',$2,true)`,[endpointId,encryptWebhookSecret("outbox-test-secret-1234")]);
  server=app.listen(0); const address=server.address(); assert.ok(address&&typeof address!=="string"); baseUrl=`http://127.0.0.1:${address.port}`;
});

after(async()=>{
  if(server) await new Promise<void>((resolve,reject)=>server.close(error=>error?reject(error):resolve()));
  await eventQueue.obliterate({force:true}); await deliveryQueue.obliterate({force:true});
  await eventQueue.close(); await deliveryQueue.close(); await redis.quit();
  const client=await testPool.connect();
  try {
    await client.query("BEGIN"); await client.query("ALTER TABLE ledger_entries DISABLE TRIGGER USER");
    const journals=await client.query<{id:string}>(`SELECT DISTINCT e.journal_transaction_id id FROM ledger_entries e WHERE e.ledger_account_id=ANY($1::uuid[])`,[[sourceLedgerId,destinationLedgerId,platformLedgerId]]);
    const ids=[...journals.rows.map(row=>row.id),seedJournalId];
    await client.query(`DELETE FROM risk_reviews WHERE assessment_id IN (SELECT id FROM risk_assessments WHERE journal_transaction_id=ANY($1::uuid[]))`,[ids]);
    await client.query(`DELETE FROM risk_assessments WHERE journal_transaction_id=ANY($1::uuid[])`,[ids]);
    await client.query(`DELETE FROM webhook_deliveries WHERE outbox_event_id IN (SELECT id FROM outbox_events WHERE aggregate_id=ANY($1::uuid[]))`,[ids]);
    await client.query(`DELETE FROM outbox_events WHERE aggregate_id=ANY($1::uuid[])`,[ids]);
    await client.query(`DELETE FROM ledger_entries WHERE ledger_account_id=ANY($1::uuid[])`,[[sourceLedgerId,destinationLedgerId,platformLedgerId]]);
    await client.query(`DELETE FROM journal_transactions WHERE id=ANY($1::uuid[])`,[ids]);
    await client.query(`DELETE FROM idempotency_keys WHERE key LIKE $1`,[`${keyPrefix}%`]);
    await client.query(`DELETE FROM webhook_endpoints WHERE id=$1`,[endpointId]);
    await client.query(`DELETE FROM ledger_accounts WHERE id=ANY($1::uuid[])`,[[sourceLedgerId,destinationLedgerId,platformLedgerId]]);
    await client.query(`DELETE FROM accounts WHERE id=ANY($1::uuid[])`,[[sourceAccountId,destinationAccountId]]);
    await client.query("ALTER TABLE ledger_entries ENABLE TRIGGER USER"); await client.query("COMMIT");
  } catch(error) { await client.query("ROLLBACK").catch(()=>undefined); throw error; }
  finally { client.release(); }
});

test("normal relay publication enqueues the event and records published_at",async()=>{
  const event=await createTransfer("normal");
  const result=await relayOutboxBatch(testPool,eventQueue,{eventIds:[event.eventId]});
  const job=await eventQueue.getJob(event.eventId); const state=await outboxState(event.eventId);
  assert.equal(result.published,1); assert.ok(job); assert.equal(job?.data.id,event.eventId); assert.equal(job?.name,event.eventType);
  assert.ok(state.published_at); assert.equal(state.locked_until,null); assert.equal(state.last_error,null);
});

test("queue unavailable leaves outbox event unpublished and retry-eligible; recovery publishes it",async()=>{
  const event=await createTransfer("queue-recovery");
  const unavailableUrl=new URL(testRedisUrl); unavailableUrl.port="6399";
  const unavailableRedis=new Redis(unavailableUrl.toString(),{connectTimeout:300,maxRetriesPerRequest:1,retryStrategy:()=>null,enableOfflineQueue:false});
  const unavailableQueue=new Queue(`${eventQueueName}-unavailable`,{connection:unavailableRedis});
  try { await relayOutboxBatch(testPool,unavailableQueue,{eventIds:[event.eventId]}); }
  finally { await unavailableQueue.close().catch(()=>undefined); unavailableRedis.disconnect(); }
  const failed=await outboxState(event.eventId);
  assert.equal(failed.published_at,null); assert.equal(failed.locked_until,null); assert.equal(failed.attempts,1);
  assert.ok(failed.available_at.getTime()>Date.now()); assert.ok(failed.last_error);
  await testPool.query(`UPDATE outbox_events SET available_at=NOW() WHERE id=$1`,[event.eventId]);
  const recovered=await relayOutboxBatch(testPool,eventQueue,{eventIds:[event.eventId]});
  assert.equal(recovered.published,1); assert.ok((await eventQueue.getJob(event.eventId)));
  assert.ok((await outboxState(event.eventId)).published_at);
});

test("crash after enqueue leaves unpublished event and retry deduplicates the BullMQ job",async()=>{
  const event=await createTransfer("crash-window");
  await assert.rejects(relayOutboxBatch(testPool,eventQueue,{eventIds:[event.eventId],afterEnqueue:async()=>{throw new Error("simulated relay crash after enqueue");}}),/simulated relay crash/);
  const crashed=await outboxState(event.eventId); assert.equal(crashed.published_at,null); assert.ok(crashed.locked_until);
  const firstJob=await eventQueue.getJob(event.eventId); assert.ok(firstJob);
  await testPool.query(`UPDATE outbox_events SET locked_until=NOW()-INTERVAL '1 second',available_at=NOW() WHERE id=$1`,[event.eventId]);
  const retried=await relayOutboxBatch(testPool,eventQueue,{eventIds:[event.eventId]}); assert.equal(retried.published,1);
  const jobs=await eventQueue.getJobs(["waiting","active","completed","delayed","failed"]);
  assert.equal(jobs.filter(job=>job.id===event.eventId).length,1); assert.ok((await outboxState(event.eventId)).published_at);
});

test("concurrent relay batches skip locked rows and eventually publish every event",async()=>{
  const events=await Promise.all([createTransfer("relay-race-a"),createTransfer("relay-race-b"),createTransfer("relay-race-c")]);
  let signalSelected!:()=>void; const selected=new Promise<void>(resolve=>{signalSelected=resolve;});
  let release!:()=>void; const gate=new Promise<void>(resolve=>{release=resolve;});
  const eventIds=events.map(event=>event.eventId);
  const first=relayOutboxBatch(testPool,eventQueue,{eventIds,afterSelect:async()=>{signalSelected();await gate;}});
  await selected;
  const second=await relayOutboxBatch(testPool,eventQueue,{eventIds});
  assert.equal(second.claimed,0);
  release(); const firstResult=await first; assert.equal(firstResult.claimed,3); assert.equal(firstResult.published,3);
  for(const event of events){assert.ok((await eventQueue.getJob(event.eventId)));assert.ok((await outboxState(event.eventId)).published_at);}
});

test("duplicate event job processing creates one risk assessment and one webhook delivery",async()=>{
  const event=await createTransfer("duplicate-consumer");
  const record=await testPool.query<{id:string;aggregate_type:string;aggregate_id:string;payload:unknown;correlation_id:string|null}>(`SELECT id,aggregate_type,aggregate_id,payload,correlation_id FROM outbox_events WHERE id=$1`,[event.eventId]);
  const job=record.rows[0]!;
  const eventJob={id:job.id,event_type:event.eventType,aggregate_type:job.aggregate_type,aggregate_id:job.aggregate_id,payload:job.payload,correlation_id:job.correlation_id};
  const queuedFirst=await processFinancialEvent(eventJob,testPool,deliveryQueue,{endpointIds:[endpointId]});
  const queuedDuplicate=await processFinancialEvent(eventJob,testPool,deliveryQueue,{endpointIds:[endpointId]});
  const assessments=await testPool.query(`SELECT COUNT(*)::int count FROM risk_assessments WHERE journal_transaction_id=$1`,[event.transactionId]);
  const deliveries=await testPool.query<{id:string}>(`SELECT id FROM webhook_deliveries WHERE outbox_event_id=$1 AND endpoint_id=$2`,[event.eventId,endpointId]);
  assert.equal(assessments.rows[0]?.count,1);
  assert.equal(deliveries.rowCount,1);
  assert.equal(queuedFirst[0],deliveries.rows[0]!.id); assert.equal(queuedDuplicate[0],deliveries.rows[0]!.id);
  const deliveryJob=await deliveryQueue.getJob(deliveries.rows[0]!.id);
  assert.ok(deliveryJob,"expected stable BullMQ delivery job to exist");
  assert.equal(deliveryJob.id,deliveries.rows[0]!.id);
  assert.equal(deliveryJob.data.correlationId,event.correlationId);
});

test("queue recovery restores missing event and pending delivery jobs from PostgreSQL",async()=>{
  const event=await createTransfer("queue-state-recovery");
  const published=await relayOutboxBatch(testPool,eventQueue,{eventIds:[event.eventId]});
  assert.equal(published.published,1);
  const lostEventJob=await eventQueue.getJob(event.eventId); assert.ok(lostEventJob); await lostEventJob.remove();
  const deliveryId=randomUUID();
  await testPool.query(`INSERT INTO webhook_deliveries(id,outbox_event_id,endpoint_id,next_attempt_at) VALUES($1,$2,$3,NOW()+INTERVAL '1 minute')`,[deliveryId,event.eventId,endpointId]);
  const recovered=await recoverDatabaseBackedJobs(testPool,eventQueue,deliveryQueue);
  assert.ok(recovered.eventsQueued>=1);
  assert.ok(recovered.deliveriesQueued>=1);
  const restoredEvent=await eventQueue.getJob(event.eventId); assert.ok(restoredEvent); assert.equal(restoredEvent.data.correlation_id,event.correlationId);
  const restoredDelivery=await deliveryQueue.getJob(deliveryId); assert.ok(restoredDelivery); assert.equal(restoredDelivery.data.correlationId,event.correlationId);
  assert.equal(await restoredDelivery.getState(),"delayed");
});
