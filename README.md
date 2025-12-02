# Explicação simples da sua estrutura
## configuracao/ConfiguracaoListener

Configuração do kafka. Tem a função montarContainerKafka

## consumidor/Consumidor

Método que realmente escuta o Kafka.
Ai chegar uma mensagem no tópico, essa classe recebe e processa.

## entidade/Mensagem

Modelo da mensagem

## resources/application.properties

Arquivo de configurações gerais da aplicação