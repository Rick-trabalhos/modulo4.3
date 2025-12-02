package br.com.consumidor1.configuracao;

import br.com.consumidor1.entidade.Mensagem;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.mapping.DefaultJackson2JavaTypeMapper;
import org.springframework.kafka.support.serializer.JsonDeserializer;

@Configuration
public class ConfiguracaoListener {
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Mensagem> montarContainerKafka(
            final KafkaProperties propriedades
    ) {
        ConcurrentKafkaListenerContainerFactory<String, Mensagem> container =
                new ConcurrentKafkaListenerContainerFactory<>();

        container.setConsumerFactory(gerarFabricaConsumidor(propriedades));
        return container;
    }

    private ConsumerFactory<String, Mensagem> gerarFabricaConsumidor(final KafkaProperties propriedades) {

        DefaultJackson2JavaTypeMapper mapeador = new DefaultJackson2JavaTypeMapper();
        mapeador.addTrustedPackages("*");

        JsonDeserializer<Mensagem> desserializadorMensagem = new JsonDeserializer<>(Mensagem.class);
        desserializadorMensagem.setTypeMapper(mapeador);
        desserializadorMensagem.setUseTypeMapperForKey(true);

        StringDeserializer desserializadorChave = new StringDeserializer();

        return new DefaultKafkaConsumerFactory<>(
                propriedades.buildConsumerProperties(),
                desserializadorChave,
                desserializadorMensagem
        );
    }
}
