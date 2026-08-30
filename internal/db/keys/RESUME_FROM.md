# Resume From

## Cos'e' questo file

Qui scrivo cosa ho fatto in una sessione di lavoro, e da dove riprendere

### 30.08.26

#### Done
- La skiplist utilizza adesso un'allocator la cui memoria e'allocata utilizzando CGO
- L'allocator ha un numero di sotto-shard, uno per thread, e viene utilizzato il meccanismo pseudo-thread-local per allocare memoria
- E' una linked-list di blocchi da (default) 128KB
- Inoltre il "node" della CSL e' stato riscritto per fare inlining della chiave (per evitare pointer chasing); il valore e' scritto esternamente per 


#### TODO
- Test: usare sync.Pool invece del CGO per allocare/deallocare i Chunk del memory allocator
- Fare un confronto di performance con la versione C++
- Fare un post (e.g. su Linkedin)
- Far riscrivere "arena.go" e "node.go" per essere piu' self-documenting
