package com.suhash.kafka.kafka;
import org.springframework.kafka.annotation.KafkaListener; import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component; import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import java.util.regex.*;
/** At-least-once delivery + idempotent handler = effectively-once side effects. */
@Component public class OrderEventConsumer {
 private final ProcessedEventRepository processed;
 public OrderEventConsumer(ProcessedEventRepository p){processed=p;}
 @KafkaListener(topics="${app.topics.orders}") @Transactional
 public void onOrder(String payload,Acknowledgment ack){
  String key=extract(payload,"idempotencyKey");
  if(processed.existsById(key)){ ack.acknowledge(); return; } // duplicate: skip side effect
  processed.save(new ProcessedEvent(key));
  // Demo side effect would go here, in the same DB transaction as the processed marker.
  ackAfterCommit(ack);
 }
 /**
  * Ack only once the DB transaction has actually committed. Acking inside the
  * transaction would advance the offset even if the commit then failed, losing
  * the event. If the commit fails, no ack happens and Kafka redelivers.
  */
 static void ackAfterCommit(Acknowledgment ack){
  if(TransactionSynchronizationManager.isSynchronizationActive()){
   TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization(){
    @Override public void afterCommit(){ ack.acknowledge(); }
   });
  } else {
   ack.acknowledge();
  }
 }
 static String extract(String json,String field){ Matcher m=Pattern.compile("\""+field+"\"\\s*:\\s*\"([^\"]+)\"").matcher(json);
  if(!m.find()) throw new IllegalArgumentException("missing "+field); return m.group(1); }
}
