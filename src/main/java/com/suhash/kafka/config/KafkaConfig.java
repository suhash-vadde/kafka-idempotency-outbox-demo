package com.suhash.kafka.config;
import org.apache.kafka.clients.admin.NewTopic; import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.*; import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate; import org.springframework.kafka.listener.*;
import org.springframework.util.backoff.FixedBackOff;
@Configuration public class KafkaConfig {
 @Bean NewTopic orders(@Value("${app.topics.orders}")String t){return TopicBuilder.name(t).partitions(3).replicas(1).build();}
 @Bean NewTopic dlq(@Value("${app.topics.dlq}")String t){return TopicBuilder.name(t).partitions(3).replicas(1).build();} // same partition count as orders: the recoverer below keeps the source partition
 /** Retry transient failures, then dead-letter poison messages instead of blocking the partition. */
 @Bean DefaultErrorHandler errorHandler(KafkaTemplate<String,String> kafka,@Value("${app.topics.dlq}")String dlq){
  var recoverer=new DeadLetterPublishingRecoverer(kafka,(r,e)->new org.apache.kafka.common.TopicPartition(dlq,r.partition()));
  return new DefaultErrorHandler(recoverer,new FixedBackOff(1000L,3L)); }
}
