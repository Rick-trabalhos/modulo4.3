package br.com.consumidor1.consumidor;

import br.com.consumidor1.entidade.Mensagem;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

@Component
public class Consumidor {
    @RetryableTopic(
        autoCreateTopics = "false",
        backoff = @Backoff(
            multiplier = 2.0,
            delay = 15000,
            maxDelay = 54000),
        topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE)
    @KafkaListener(topics = "${spring.kafka.topic.consumidor-kafka}", groupId = "${spring.kafka.consumer.group-id}", containerFactory = "montarContainerKafka")
    public void receberMensagem(
            @Payload ConsumerRecord<String, Mensagem> mensagem) {
        System.out.println("Mensagem recebida: " + mensagem.value().texto());
        System.out.println("Chave: " + mensagem.key());
    }
}