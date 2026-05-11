# Middleware Publish/Subscribe - Programação Distribuída

Projeto desenvolvido para a disciplina de **Programação Distribuída**.

O objetivo é implementar um middleware baseado na arquitetura **Publish/Subscribe**, contendo:

- Broker responsável por gerenciar tópicos, inscrições e publicações;
- Biblioteca cliente para abstrair a comunicação com o middleware;
- Aplicações de exemplo com publicadores e consumidores;
- Estratégia de balanceamento de carga entre múltiplas instâncias de broker.

---

## 1. Arquitetura

A solução possui três partes principais:

```txt
Aplicações clientes
        |
        v
Biblioteca PubSubClient
        |
        v
Múltiplas instâncias de Broker
```

Os clientes não conversam diretamente entre si. Toda comunicação passa pelo broker.

A biblioteca `PubSubClient` oferece transparência para a aplicação cliente. O código da aplicação chama apenas métodos como:

```python
client.publish("avisos", {"titulo": "Reunião de pais"})
client.subscribe("notas", callback)
client.unsubscribe("notas")
```

Internamente, a biblioteca decide qual broker será usado para cada tópico.

---

## 2. Protocolo de Comunicação

A comunicação entre cliente e broker usa **sockets TCP**.

As mensagens são enviadas em formato **JSON por linha**.

### Publicar mensagem

```json
{
  "action": "publish",
  "topic": "avisos",
  "payload": {
    "titulo": "Reunião de pais",
    "descricao": "A reunião será às 19h"
  }
}
```

### Inscrever-se em um tópico

```json
{
  "action": "subscribe",
  "topic": "avisos"
}
```

### Remover inscrição

```json
{
  "action": "unsubscribe",
  "topic": "avisos"
}
```

### Mensagem entregue ao consumidor

```json
{
  "type": "message",
  "topic": "avisos",
  "payload": {
    "titulo": "Reunião de pais",
    "descricao": "A reunião será às 19h"
  }
}
```

---

## 3. Funcionamento do Broker

O broker mantém uma estrutura com os tópicos ativos e seus clientes inscritos.

Exemplo interno:

```python
topics = {
    "avisos": [cliente1, cliente2],
    "notas": [cliente2]
}
```

Os tópicos são criados em tempo de execução.

Quando um cliente se inscreve em um tópico que ainda não existe, o broker cria esse tópico automaticamente.

Quando não há mais clientes inscritos, o tópico é removido.

---

## 4. Bufferização de Mensagens

Cada tópico possui uma fila de mensagens.

Isso permite que o broker continue recebendo novas publicações mesmo enquanto está entregando mensagens anteriores aos consumidores.

A implementação usa `Queue` e `threading`.

Para cada tópico existe uma thread responsável por encaminhar as mensagens daquele tópico.

Assim, o recebimento de mensagens e o envio para consumidores acontecem de forma independente.

---

## 5. Mensagens sem inscritos

Quando uma mensagem é publicada em um tópico sem consumidores inscritos, a mensagem é descartada.

O cliente publicador recebe uma resposta informando isso. Na biblioteca cliente, as operações `publish`, `subscribe` e `unsubscribe` retornam a resposta enviada pelo broker:

```json
{
  "status": "discarded",
  "message": "Mensagem descartada: tópico 'avisos' não possui inscritos"
}
```

---

## 6. Balanceamento de Carga

A solução usa balanceamento por **hash estável do tópico**.

A biblioteca cliente possui uma lista de brokers disponíveis:

```python
BROKERS = [
    ("127.0.0.1", 5001),
    ("127.0.0.1", 5002),
    ("127.0.0.1", 5003),
]
```

Para decidir qual broker será usado, a biblioteca aplica um hash MD5 simples sobre o nome do tópico:

```python
digest = hashlib.md5(topic.encode("utf-8")).hexdigest()
index = int(digest, 16) % len(brokers)
```

Dessa forma, clientes diferentes sempre calculam o mesmo broker para um mesmo tópico.

Isso é importante porque os inscritos de um tópico precisam estar no mesmo broker que recebe as publicações daquele tópico.

A aplicação cliente não precisa saber disso. Essa lógica fica escondida dentro da biblioteca, garantindo transparência.

---

## 7. Cenário de Teste

O cenário escolhido simula um sistema escolar.

### Tópicos usados

Foram usados 4 tópicos:

- `avisos`
- `notas`
- `frequencia`
- `eventos`

### Publicadores

#### `publisher_secretaria.py`

Publica mensagens nos tópicos:

- `avisos`
- `eventos`

#### `publisher_professor.py`

Publica mensagens nos tópicos:

- `notas`
- `frequencia`

### Consumidores

#### `subscriber_aluno.py`

Consome mensagens dos tópicos:

- `avisos`
- `notas`
- `eventos`

Depois de alguns segundos, remove a inscrição em `eventos` para demonstrar o uso de `unsubscribe`.

#### `subscriber_responsavel.py`

Consome mensagens dos tópicos:

- `avisos`
- `notas`
- `frequencia`
- `eventos`

---

## 8. Como executar

### Requisito

Python 3.10 ou superior.

O projeto usa apenas bibliotecas padrão do Python.

---

### Terminal 1: iniciar broker 1

```bash
python3 broker/broker.py --port 5001
```

### Terminal 2: iniciar broker 2

```bash
python3 broker/broker.py --port 5002
```

### Terminal 3: iniciar broker 3

```bash
python3 broker/broker.py --port 5003
```

Também é possível iniciar os três brokers com:

```bash
./run_brokers.sh
```

---

### Terminal 4: iniciar consumidor aluno

```bash
python3 examples/subscriber_aluno.py
```

### Terminal 5: iniciar consumidor responsável

```bash
python3 examples/subscriber_responsavel.py
```

### Terminal 6: publicar mensagens da secretaria

```bash
python3 examples/publisher_secretaria.py
```

### Terminal 7: publicar mensagens do professor

```bash
python3 examples/publisher_professor.py
```

---

## 9. Explicação para apresentação

Este projeto implementa um middleware Publish/Subscribe com brokers, tópicos dinâmicos, publicação de mensagens, inscrição e cancelamento de inscrição.

O broker recebe conexões TCP dos clientes e processa mensagens JSON. Os clientes podem publicar mensagens em um tópico ou se inscrever para receber mensagens daquele tópico.

Quando um tópico ainda não existe, ele é criado automaticamente no momento da inscrição. Quando o último inscrito sai, o tópico é removido.

As mensagens são bufferizadas usando filas. Isso permite que o broker receba novas publicações mesmo enquanto ainda está entregando mensagens anteriores.

A solução também possui balanceamento de carga. Em vez de todos os clientes usarem sempre o mesmo broker, a biblioteca cliente escolhe o broker com base no hash do tópico. Assim, diferentes tópicos podem ser distribuídos entre diferentes brokers.

A principal transparência do sistema está na biblioteca cliente. A aplicação não precisa saber qual broker será usado. Ela apenas chama `publish`, `subscribe` ou `unsubscribe`.

---

## 10. Limitações e melhorias futuras

Possíveis melhorias futuras:

- Persistir mensagens em banco de dados;
- Adicionar autenticação de clientes;
- Criar interface gráfica para monitorar tópicos;
- Implementar replicação entre brokers;
- Permitir filtros por conteúdo da mensagem;
- Criar confirmação de entrega por consumidor.
