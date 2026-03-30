### Reset offset
```
docker exec -it users-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group graph-projector \
  --topic postgres.users.t_users \
  --reset-offsets \
  --to-earliest \
  --execute
```

### Verify Nodes
```
docker exec -it users-neo4j cypher-shell -u neo4j -p neo4jpassword "MATCH (n) RETURN n LIMIT 25;"
```

### Verify Relationships
```
docker exec -it users-neo4j cypher-shell -u neo4j -p neo4jpassword "MATCH ()-[r]->() RETURN r LIMIT 25;"
```

### Verify Nodes + Relationships
```
docker exec -it users-neo4j cypher-shell -u neo4j -p neo4jpassword "MATCH (n)-[r]->(m) RETURN n,r,m LIMIT 25;"
```