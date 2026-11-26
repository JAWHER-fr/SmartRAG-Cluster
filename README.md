# SmartRAG Cluster

## Distributed Retrieval-Augmented Generation System

SmartRAG is a distributed **RAG (Retrieval-Augmented Generation)** system built with **Python, Flask, PostgreSQL and Ollama**.

The system runs on two nodes (A and B) that cooperate to store documents, replicate data, perform semantic search and generate answers using a local AI model.

---

## 🚀 Main Features

- 📄 Upload and processing of PDF, DOCX and text documents
- ✂️ Automatic document chunking
- 🧠 Semantic embeddings using `nomic-embed-text`
- 🔎 Vector similarity search using cosine similarity
- 🤖 Answer generation using `llama3.2:3b`
- 🗄️ PostgreSQL storage
- 🔄 Data replication between two nodes
- 🔗 Event journal and vector clocks for synchronization
- ⚡ Parallel document indexing
- 🔀 Automatic node redirection when a node is busy
- 🛡️ Failover support when one node becomes unavailable
- 🌐 Web interface
- 🧪 Automated cluster tests
- 💻 Local AI inference using Ollama

---

## 🏗️ Architecture

SmartRAG uses two Flask nodes:

```text
                    ┌──────────────────────┐
                    │      Web Browser     │
                    │   SmartRAG Web UI    │
                    └──────────┬───────────┘
                               │
                               ▼
                    ┌──────────────────────┐
                    │       Node A         │
                    │      Flask :5000     │
                    │                      │
                    │ PostgreSQL           │
                    │ smartrag_a           │
                    └──────────┬───────────┘
                               │
                    Replication / Sync
                               │
                               ▼
                    ┌──────────────────────┐
                    │       Node B         │
                    │      Flask :5001     │
                    │                      │
                    │ PostgreSQL           │
                    │ smartrag_b           │
                    └──────────────────────┘

                         │
                         ▼
                 ┌─────────────────┐
                 │     Ollama      │
                 │                 │
                 │ llama3.2:3b     │
                 │ nomic-embed-text│
                 └─────────────────┘
```

### Components

**Node A and Node B**

Both nodes use the same Python code but run with different ports and database configurations.

**PostgreSQL**

Each node has its own database:

```text
Node A → smartrag_a
Node B → smartrag_b
```

**Ollama**

Ollama provides the local AI runtime.

Two models are used:

- `nomic-embed-text` → generates embeddings
- `llama3.2:3b` → generates natural-language answers

> Ollama is the AI runtime. `llama3.2:3b` is the LLM used to generate answers.

---

## 🧠 How SmartRAG Works

### 1. Document Upload

A user uploads a document through the web interface.

Supported formats:

- PDF
- DOCX
- TXT and other text files

### 2. Text Extraction

The system extracts the text from the document.

### 3. Chunking

The document is divided into smaller pieces.

Current configuration:

```text
Chunk size: 500 characters
Overlap: 60 characters
```

The overlap helps preserve context between consecutive chunks.

### 4. Embedding Generation

Each chunk is transformed into a numerical vector using:

```text
nomic-embed-text
```

These vectors are stored in PostgreSQL.

### 5. Question

The user asks a question through the web interface.

The question is also converted into an embedding.

### 6. Semantic Search

SmartRAG compares the question embedding with document chunk embeddings using **cosine similarity**.

The most relevant chunks are selected.

### 7. Answer Generation

The retrieved chunks are sent as context to:

```text
llama3.2:3b
```

The model generates the final answer.

This is the **RAG process**:

```text
Document
   ↓
Text extraction
   ↓
Chunking
   ↓
Embeddings
   ↓
PostgreSQL
   ↓
User question
   ↓
Question embedding
   ↓
Similarity search
   ↓
Relevant chunks
   ↓
llama3.2:3b
   ↓
Final answer
```

---

## 🔄 Distributed Replication

SmartRAG is not a simple single-server RAG application.

The system contains two nodes:

```text
Node A ↔ Node B
```

When documents or events are created, the nodes synchronize their information.

The project uses:

- Event journal
- Vector clocks
- Replication between peers
- Periodic synchronization

This allows the two nodes to maintain consistent information.

---

## 🛡️ Failover

The system is designed to continue operating when one node becomes unavailable.

For example:

```text
             Node A
              ❌
              │
              │ unavailable
              ▼

             Node B
              ✅
              │
              ▼
          Continue serving
```

If one node is stopped, the other node can continue processing requests when possible.

This behavior was tested during the development of the project.

---

## ⚡ Load Management

SmartRAG also includes basic load management.

The number of active requests can be controlled using:

```text
MAX_ACTIF
```

If a node is busy and the peer node is available, the request can be redirected to the other node.

This provides better distribution of requests between the two servers.

---

## 🗄️ Database

SmartRAG uses PostgreSQL.

The project uses two databases:

```text
smartrag_a
smartrag_b
```

The application creates and uses tables for:

- Events
- Documents
- Document chunks
- Messages

The PostgreSQL databases themselves are **not included in this repository**.

They are local runtime data and should be created when setting up the project.

---

## 🛠️ Technologies

| Technology | Role |
|---|---|
| Python | Main programming language |
| Flask | REST API and web server |
| PostgreSQL | Data storage |
| NumPy | Vector operations |
| Ollama | Local AI runtime |
| llama3.2:3b | Language model |
| nomic-embed-text | Embedding model |
| HTML/CSS/JavaScript | Web interface |
| Git/GitHub | Version control |

---

## 📁 Project Structure

```text
SmartRAG-Cluster/
│
├── noeud.py
├── ia.py
├── stockage.py
├── client.py
├── test_cluster.py
├── requirements.txt
├── README.md
├── .gitignore
│
└── web/
    └── index.html
```

### Main files

#### `noeud.py`

Main Flask server.

It manages:

- Document upload
- Question answering
- Semantic search
- Replication
- Synchronization
- Node communication
- Load management

#### `ia.py`

Manages the AI functionality:

- Embedding generation
- LLM requests
- Ollama communication
- Fake AI mode for testing

#### `stockage.py`

Manages PostgreSQL:

- Database connection
- Tables
- Documents
- Chunks
- Events
- Messages

#### `client.py`

Command-line client used to communicate with the cluster.

#### `test_cluster.py`

Automated tests for the distributed cluster.

#### `web/index.html`

Web interface used to interact with SmartRAG.

---

## ⚙️ Installation

### 1. Clone the repository

```bash
git clone https://github.com/JAWHER-fr/SmartRAG-Cluster.git
cd SmartRAG-Cluster
```

### 2. Install Python dependencies

```bash
pip install -r requirements.txt
```

### 3. Install PostgreSQL

Create two PostgreSQL databases:

```text
smartrag_a
smartrag_b
```

The application uses the following default connection format:

```text
postgresql://postgres:postgres@localhost:5432/smartrag_a
```

and:

```text
postgresql://postgres:postgres@localhost:5432/smartrag_b
```

Change the credentials if your PostgreSQL installation uses a different username or password.

---

## 🤖 Install Ollama

Install Ollama and download the required models:

```bash
ollama pull nomic-embed-text
```

```bash
ollama pull llama3.2:3b
```

Make sure Ollama is running before starting the SmartRAG nodes.

---

## ▶️ Running the Cluster

### Start Node A

Open a terminal:

```powershell
$env:IA_MODE="ollama"
$env:DATABASE_URL="postgresql://postgres:YOUR_PASSWORD@localhost:5432/smartrag_a"

python noeud.py A 5000 http://127.0.0.1:5001
```

### Start Node B

Open another terminal:

```powershell
$env:IA_MODE="ollama"
$env:DATABASE_URL="postgresql://postgres:YOUR_PASSWORD@localhost:5432/smartrag_b"

python noeud.py B 5001 http://127.0.0.1:5000
```

The web interface is available at:

```text
http://127.0.0.1:5000
```

---

## 🧪 Testing

The project also includes automated cluster tests.

The test suite can verify:

- Node availability
- Document ingestion
- Replication
- Question answering
- Synchronization
- Failover behavior

The project was tested with two independent PostgreSQL databases and two Flask nodes.

---

## 🔧 AI Testing Modes

SmartRAG supports two AI modes.

### Ollama mode

Used for real AI processing:

```powershell
$env:IA_MODE="ollama"
```

This uses:

```text
nomic-embed-text
llama3.2:3b
```

### Fake mode

Used to test the distributed architecture without requiring real AI inference:

```powershell
$env:IA_MODE="fake"
```

Fake mode is useful for testing replication, failover and cluster behavior.

---

## 🔐 Security Note

Do not commit sensitive information such as:

- PostgreSQL passwords
- API keys
- `.env` files
- Private credentials
- Personal documents

The repository includes a `.gitignore` file to prevent environment configuration files from being committed.

---

## 📌 Project Status

The following features have been implemented and tested:

- [x] Two-node Flask cluster
- [x] PostgreSQL storage
- [x] Document upload
- [x] PDF processing
- [x] Document chunking
- [x] Embedding generation
- [x] Semantic search
- [x] Local LLM generation
- [x] Ollama integration
- [x] Data replication
- [x] Event journal
- [x] Vector clocks
- [x] Failover
- [x] Load management
- [x] Web interface
- [x] Cluster testing


GitHub:

https://github.com/JAWHER-fr
