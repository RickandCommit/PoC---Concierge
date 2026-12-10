# Architettura PoC — NEXUM Concierge

> Stato: bozza per la revisione di team · Stack: Rails 8 (API) · PostgreSQL + pgvector · Solid Queue · ActiveStorage · Docling Serve · AWS Bedrock · Angular
> Riferimenti: `Analisi dei Requisiti` v0.11.0, `Specifiche API NEXUM` **v0.8 (10/12/2026)**, `workflow_RAG.md` (chunking e retrieval **non** sono ripetuti qui).

**Come leggerlo.** La §1 fissa lo schema dati, la §2 i dettagli pratici della pipeline di ingestione (parte centrale), la §3 i contratti JSON allineati alla v0.8 delle specifiche NEXUM, la §4 la review dei 6 endpoint interni Angular → Rails, la §5 il confronto esagonale / a livelli per le slide.

Le informazioni su modelli Bedrock e API di Docling Serve sono state verificate sulla documentazione ufficiale (dicembre 2026). I punti ancora da confermare sono raccolti nella §6.

---

## 1. Schema DB minimo (PostgreSQL + pgvector)

### 1.1 Tabelle

Le 5 tabelle richieste, più 2 necessarie per far funzionare chat e invio richieste.

| Tabella | Scopo | Note |
|---|---|---|
| `buckets` | Contenitori di fonti | Due bucket di partenza: `company_policy` e `product_manual` (RB-07) |
| `documents` | Un PDF caricato (una versione) | Il file è in ActiveStorage; qui stato, versione, errori |
| `document_chunks` | Porzioni di testo + `vector(1024)` | Indice HNSW (e GIN opzionale per la ricerca lessicale) |
| `chat_sessions` | Una sessione di chat | Serve per `session_id` e per UC1.4 (nuova sessione) |
| `messages` | Messaggi della sessione | Se si usa `ruby_llm` la tabella la genera il suo generatore: aggiungere `kind` e `payload` |
| `leave_drafts` | Bozza di richiesta ferie/permessi | Tiene `preview_digest` e `Idempotency-Key` lato server (RB-12) |
| `audit_logs` | Tracciamento operazioni e fonti | RQ-005 / UC15: mai token o segreti |

```mermaid
erDiagram
  buckets ||--o{ documents : contiene
  documents ||--o{ document_chunks : "suddiviso in"
  documents ||--o| documents : "sostituisce (supersedes_id)"
  chat_sessions ||--o{ messages : contiene
  chat_sessions ||--o{ leave_drafts : prepara
  chat_sessions ||--o{ audit_logs : genera
```

### 1.2 DDL

```sql
CREATE EXTENSION IF NOT EXISTS vector;

-- Bucket -------------------------------------------------------------
CREATE TABLE buckets (
  id          bigserial PRIMARY KEY,
  slug        text NOT NULL UNIQUE,            -- 'company_policy' | 'product_manual'
  name        text NOT NULL,
  kind        text NOT NULL CHECK (kind IN ('company_policy','product_manual')),
  description text,
  retired_at  timestamptz,
  created_at  timestamptz NOT NULL DEFAULT now()
);

-- Documenti (una riga = una versione di un PDF) ----------------------
CREATE TABLE documents (
  id                    bigserial PRIMARY KEY,
  bucket_id             bigint NOT NULL REFERENCES buckets(id),
  title                 text NOT NULL,
  original_filename     text NOT NULL,
  version               integer NOT NULL DEFAULT 1,
  supersedes_id         bigint REFERENCES documents(id),  -- versione sostituita (UC12)
  status                text NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending','processing','ready','failed')),
  retired_at            timestamptz,                       -- ritiro logico (UC13)
  checksum              text,                              -- blob.checksum: rileva ricaricamenti
  byte_size             bigint,
  page_count            integer,
  docling_task_id       text,                              -- permette di riprendere il polling
  converted_markdown    text,                              -- output di Docling, salvato subito
  error_code            text,                              -- es. conversion_failed, no_text_extractable
  error_message         text,                              -- testo leggibile (UC14.1)
  error_detail          text,                              -- dettaglio tecnico, mai mostrato in chat
  embedding_model       text,                              -- es. 'cohere.embed-v4:0'
  embedding_dimensions  integer,
  embedding_tokens      integer,                           -- consumo tracciato (RP-001)
  uploaded_by           text,                              -- riferimento all'admin (PoC: stringa)
  processing_started_at timestamptz,
  ready_at              timestamptz,
  created_at            timestamptz NOT NULL DEFAULT now(),
  updated_at            timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX idx_documents_bucket_status ON documents (bucket_id, status);

-- Chunk + embedding --------------------------------------------------
CREATE TABLE document_chunks (
  id            bigserial PRIMARY KEY,
  document_id   bigint NOT NULL REFERENCES documents(id),
  ordinal       integer NOT NULL,
  content       text NOT NULL,                    -- testo mostrato e citato
  section_path  text[] NOT NULL DEFAULT '{}',     -- gerarchia dei titoli (citazione di sezione)
  page_start    integer,
  page_end      integer,
  token_count   integer,
  metadata      jsonb NOT NULL DEFAULT '{}',
  embedding     vector(1024) NOT NULL,            -- N = 1024, vedi §2.6
  content_tsv   tsvector GENERATED ALWAYS AS (to_tsvector('italian', content)) STORED, -- opzionale: ricerca lessicale
  created_at    timestamptz NOT NULL DEFAULT now(),
  UNIQUE (document_id, ordinal)
);
CREATE INDEX idx_chunks_embedding_hnsw
  ON document_chunks USING hnsw (embedding vector_cosine_ops);   -- m=16, ef_construction=64 (default)
CREATE INDEX idx_chunks_tsv ON document_chunks USING gin (content_tsv);

-- Chat ----------------------------------------------------------------
CREATE TABLE chat_sessions (
  id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  employee_ref  text NOT NULL,                    -- id opaco NEXUM (o utente di prova nel PoC)
  role          text NOT NULL DEFAULT 'employee' CHECK (role IN ('employee','admin')),
  time_zone     text NOT NULL DEFAULT 'Europe/Rome',   -- dal lookup NEXUM (fuso della sede alla data della chiamata)
  status        text NOT NULL DEFAULT 'active' CHECK (status IN ('active','closed')),
  started_at    timestamptz NOT NULL DEFAULT now(),
  closed_at     timestamptz
);

CREATE TABLE messages (
  id              bigserial PRIMARY KEY,
  chat_session_id uuid NOT NULL REFERENCES chat_sessions(id),
  role            text NOT NULL CHECK (role IN ('user','assistant','tool')),
  kind            text,        -- rag | abstention | balances | leave_preview | policy_denied | ... (§4.3)
  content         text NOT NULL,
  payload         jsonb NOT NULL DEFAULT '{}',    -- citations, balances, leave_preview come inviati al frontend
  model_id        text,
  input_tokens    integer,
  output_tokens   integer,
  created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX idx_messages_session ON messages (chat_session_id, id);

-- Bozza di richiesta ferie/permessi (RB-12) ------------------------
CREATE TABLE leave_drafts (
  id                      uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  chat_session_id         uuid NOT NULL REFERENCES chat_sessions(id),
  status                  text NOT NULL DEFAULT 'collecting'
                          CHECK (status IN ('collecting','awaiting_confirmation','confirmed',
                                            'submitted','failed','cancelled')),
  payload                 jsonb NOT NULL DEFAULT '{}',   -- record_type, all_day, date/ore locali, notes
  payload_hash            text,                          -- cambia a ogni modifica, NOTE incluse
  preview_digest          text,                          -- da NEXUM; la nota NON entra nell'impronta
  preview_snapshot        jsonb NOT NULL DEFAULT '{}',   -- il riepilogo mostrato all'utente
  idempotency_key         uuid,                          -- salvata PRIMA del primo invio
  first_sent_at           timestamptz,                   -- la chiave NEXUM vale 24 h dalla prima chiamata
  nexum_request_id        uuid,
  nexum_status            text,                          -- pending | approved (stato alla creazione)
  confirmed_at            timestamptz,
  created_at              timestamptz NOT NULL DEFAULT now(),
  CHECK (payload->>'notes' IS NULL OR char_length(payload->>'notes') <= 255)   -- limite NEXUM dalla v0.7
);
CREATE UNIQUE INDEX idx_drafts_idem ON leave_drafts (idempotency_key) WHERE idempotency_key IS NOT NULL;

-- Audit ---------------------------------------------------------------
CREATE TABLE audit_logs (
  id              bigserial PRIMARY KEY,
  occurred_at     timestamptz NOT NULL DEFAULT now(),
  chat_session_id uuid REFERENCES chat_sessions(id),
  employee_ref    text,
  capability      text NOT NULL,   -- company_knowledge | product_knowledge | personal_data | request_submission | backoffice
  operation       text,            -- es. attendance.preview, attendance.create, document.upload
  outcome         text NOT NULL,   -- success | abstained | rejected | error
  error_code      text,            -- il `code` di NEXUM, se presente
  http_status     integer,         -- stato HTTP della chiamata a NEXUM (mai mostrato all'utente)
  x_request_id    text,            -- assegnato da NEXUM, preso dalla risposta
  idempotency_key uuid,
  details         jsonb NOT NULL DEFAULT '{}'   -- fonti usate (document_id, versione, chunk_id) e altro, SANIFICATO
);
CREATE INDEX idx_audit_time ON audit_logs (occurred_at);
```

In Rails: gem `neighbor` per `t.vector :embedding, limit: 1024` e per l'indice HNSW nelle migration.

### 1.3 Scelte che contano

- **Eleggibilità per il retrieval.** Un chunk è consultabile solo se `documents.status = 'ready'`, `documents.retired_at IS NULL` e `buckets.retired_at IS NULL`. Il filtro si applica **al momento della query**, quindi ritiri e sostituzioni valgono subito anche per le chat già aperte (RF-036).
- **Sostituzione (UC12).** Il nuovo documento nasce con `supersedes_id` valorizzato. Solo quando arriva a `ready`, **in una sola transazione** si imposta `retired_at` sul precedente. Se l'elaborazione fallisce, la vecchia versione resta consultabile.
- **Nessuno stato parziale visibile.** I chunk si inseriscono mentre il documento è ancora `processing`: finché non passa a `ready` non sono eleggibili.
- **`documents.status` ha 4 valori** (`pending | processing | ready | failed`) per coincidere con l'API del Backoffice (§4.7). I passi interni (convert, embed) si leggono dai log dei job.
- **Citazioni.** Per il PoC sono in `messages.payload` e in `audit_logs.details`. Se servono query sullo storico, la tabella successiva è `message_citations(message_id, chunk_id, document_id, rank, score)`.
- **Audit verso NEXUM.** Per ogni chiamata si salvano `x_request_id`, stato HTTP e `code` dell'eventuale errore; per un inserimento anche `idempotency_key` e id della richiesta ricevuto. Mai token né segreti (specifiche §8.3).
- **Contenuto sensibile.** `messages` contiene ciò che il dipendente scrive e può includere dati personali: fissare con Eggon una regola di conservazione.
- **Rispetto allo schema "completo"** discusso in precedenza (fonte logica + versioni + puntatore `current_version_id`), qui fonte e versione sono unite in `documents`. Si può espandere senza cambiare i chunk.

---

## 2. Pipeline di ingestione — dettagli pratici

Ambito: solo ciò che sta **attorno** a `workflow_RAG.md`. Il passo "chunking" sotto è un segnaposto per quel workflow.

```mermaid
flowchart LR
  A[POST /backoffice/documents] --> B[ActiveStorage: file su S3<br/>documents.status = pending]
  B --> C[ConvertJob<br/>Docling async]
  C -->|md salvato in DB<br/>status = processing| D[IndexJob]
  D --> E[pulizia testo §2.5]
  E --> F[chunking: workflow_RAG.md]
  F --> G[embedding Bedrock §2.6]
  G --> H[insert chunk + attivazione<br/>status = ready]
  C -. errore permanente .-> X[failed]
  D -. errore permanente .-> X
```

### 2.1 Upload e ActiveStorage

- `Document has_one_attached :file`. Ogni versione ha il **proprio blob**: non sostituire mai l'allegato di un documento esistente, si crea un nuovo `Document` (UC12, storicizzazione).
- **Validazioni sincrone** (UC11.1) nel controller/model, perché ActiveStorage non ne ha di sue: dimensione ≤ 10 MB (413), `blob.content_type == "application/pdf"` (415), primi byte `%PDF-`, file non vuoto (422). Il content type è rilevato da Marcel dai byte, non dall'estensione.
- Un PDF cifrato o corrotto si scopre solo in conversione: è un errore **asincrono** (`failed`).
- Servizio di storage: S3 in produzione (la scelta di NEXUM per i documenti), `Disk` in sviluppo.
- Il job parte da un `after_create_commit`, esplicito, così non può partire prima del commit.
- La risposta del POST è `202 Accepted` con il documento in stato `pending`; il frontend legge poi lo stato con `GET /backoffice/documents` (§4.7).
- Il `checksum` del blob permette di avvisare se l'admin ricarica un file già presente.

### 2.2 Solid Queue

- Rails 8 usa Solid Queue come adapter predefinito, con PostgreSQL (`SKIP LOCKED`). In produzione le code stanno in un database separato; nel PoC si può tenerle nello stesso database per semplificare Docker.
- **Coda dedicata `ingestion`** con 1–2 thread: la capacità reale è quella di Docling, non di Rails. La chat non deve condividerla.

```yaml
# config/queue.yml
production:
  dispatchers:
    - polling_interval: 1
      batch_size: 500
  workers:
    - queues: ingestion
      threads: 2
      processes: 1
    - queues: "*"
      threads: 3
```

- `limits_concurrency` per documento evita due elaborazioni parallele della stessa riga.
- **Errori transitori** (timeout Docling, throttling Bedrock): `retry_on` con attesa crescente. **Errori permanenti** (PDF cifrato, nessun testo, 4xx di Docling): `discard_on` con `error_code` e `error_message` leggibile, stato `failed`.
- **Idempotenza dei job.** Ogni passo si può rilanciare: `IndexJob` cancella i chunk del documento e li reinserisce in transazione; le transizioni di stato sono condizionate (`UPDATE … WHERE status = '…'`).
- **Job "reaper"** ricorrente (`config/recurring.yml`) che porta a `failed` i documenti fermi in `processing` oltre una soglia (es. 30 minuti): un worker morto a metà non deve lasciare la fonte "in corso" per sempre.

### 2.3 Chiamata HTTP a Docling Serve

Si usa l'**API asincrona**: la conversione di un PDF scansionato con OCR può superare i tempi della chiamata sincrona.

| Passo | Chiamata | Note |
|---|---|---|
| Invio | `POST /v1/convert/file/async` (multipart) | campo file `files`; risponde con `task_id` e `task_status` |
| Stato | `GET /v1/status/poll/{task_id}` | valori: `pending`, `started`, `success`, `failure` |
| Risultato | `GET /v1/result/{task_id}` | il markdown è in `document.md_content` |

Opzioni consigliate (campi del form):

| Opzione | Valore | Perché |
|---|---|---|
| `to_formats` | `md` | l'output che alimenta il chunking |
| `do_ocr` | `true` | gestisce anche i PDF scansionati (AdR VE-2.2) |
| `force_ocr` | `false` | OCR solo dove manca il testo |
| `ocr_lang` | italiano | i nomi dipendono dal motore OCR installato (es. `it` per EasyOCR, `ita` per Tesseract): verificare |
| `image_export_mode` | `placeholder` | il default è `embedded`: immagini in base64 dentro il markdown, che lo gonfia senza utilità |
| `table_mode` | `accurate` | le tabelle dei regolamenti contano; passare a `fast` se i tempi lo richiedono |

Autenticazione: se il server ha `DOCLING_SERVE_API_KEY`, ogni richiesta porta `X-Api-Key`. Il servizio resta raggiungibile solo dalla rete interna: i documenti non escono dall'infrastruttura di Eggon.

**Due trappole da gestire:**

1. `task_status: "success"` **non** garantisce che il documento sia stato convertito: un formato non supportato produce un task riuscito con contatori di fallimento e stato di documento in errore. Controllare sempre lo `status` e gli `errors` del risultato (`partial_success` trattato come `failed` nel PoC).
2. Il server può eliminare i risultati dopo un tempo configurabile: **salvare subito il markdown** in `documents.converted_markdown`, non rileggerlo più tardi.

```ruby
# app/services/docling_client.rb
class DoclingClient
  class TransientError < StandardError; end
  class PermanentError < StandardError; end

  def initialize(base_url: ENV.fetch("DOCLING_URL"), api_key: ENV["DOCLING_API_KEY"])
    @http = Faraday.new(url: base_url) do |f|
      f.request :multipart
      f.response :json, content_type: /\bjson/
      f.options.open_timeout = 5
      f.options.timeout = 30                 # timeout della singola chiamata, non della conversione
      f.headers["X-Api-Key"] = api_key if api_key
    end
  end

  # Ritorna il task_id
  def submit(io, filename:)
    resp = @http.post("/v1/convert/file/async",
      files: Faraday::Multipart::FilePart.new(io, "application/pdf", filename),
      to_formats: "md", do_ocr: "true", force_ocr: "false",
      image_export_mode: "placeholder", table_mode: "accurate")
    raise_for(resp)
    resp.body.fetch("task_id")
  end

  # :pending | :started | :success | :failure
  def status(task_id)
    resp = @http.get("/v1/status/poll/#{task_id}")
    raise_for(resp)
    resp.body.fetch("task_status").to_sym
  end

  # Ritorna il markdown o solleva PermanentError
  def markdown(task_id)
    resp = @http.get("/v1/result/#{task_id}")
    raise_for(resp)
    body = resp.body
    unless body["status"] == "success" && Array(body["errors"]).empty?
      raise PermanentError, "conversion_failed: #{body['status']} #{Array(body['errors']).first}"
    end
    md = body.dig("document", "md_content").to_s
    raise PermanentError, "no_text_extractable" if md.strip.empty?
    md
  end

  private

  def raise_for(resp)
    return if resp.success?
    raise TransientError, "docling #{resp.status}" if resp.status >= 500 || resp.status == 429
    raise PermanentError, "docling #{resp.status}"
  end
end
```

```ruby
# app/jobs/documents/convert_job.rb
class Documents::ConvertJob < ApplicationJob
  queue_as :ingestion
  limits_concurrency to: 1, key: ->(document) { document.id }, duration: 30.minutes
  retry_on Faraday::TimeoutError, Faraday::ConnectionFailed, DoclingClient::TransientError,
           wait: :polynomially_longer, attempts: 5
  discard_on(DoclingClient::PermanentError) { |job, e| job.arguments.first.mark_failed!(e.message) }

  POLL_EVERY = 5.seconds
  DEADLINE   = 20.minutes

  def perform(document)
    client = DoclingClient.new
    document.start_processing!                       # pending -> processing (una sola volta)

    if document.docling_task_id.blank?
      document.file.blob.open do |io|                # tempfile: nessun PDF intero in RAM
        document.update!(docling_task_id: client.submit(io, filename: document.original_filename))
      end
    end

    case client.status(document.docling_task_id)
    when :success
      document.update!(converted_markdown: client.markdown(document.docling_task_id))
      Documents::IndexJob.perform_later(document)
    when :failure
      raise DoclingClient::PermanentError, "conversion_failed"
    else
      raise DoclingClient::PermanentError, "conversion_timeout" if document.processing_started_at < DEADLINE.ago
      self.class.set(wait: POLL_EVERY).perform_later(document)   # non occupa un thread mentre attende
    end
  end
end
```

Il polling si ri-accoda invece di bloccare il worker: con `docling_task_id` salvato, dopo un riavvio si riprende dal task già avviato.

### 2.4 Cosa passa a `IndexJob`

`IndexJob` legge `converted_markdown`, lo pulisce (§2.5), poi esegue chunking e retrieval secondo `workflow_RAG.md`, calcola gli embedding (§2.6) e chiude con una transazione:

1. `DELETE` dei chunk già presenti per quel documento (rilancio sicuro);
2. `insert_all` dei chunk a blocchi, con `embedding_model` e `embedding_dimensions` sul documento;
3. `status = 'ready'`, `ready_at = now()`; se `supersedes_id` è valorizzato, `retired_at = now()` sul documento sostituito.

### 2.5 Pulizia del testo (footer e caratteri invisibili)

Va eseguita **prima** del chunking e dell'embedding: un footer ripetuto su ogni pagina finisce in ogni chunk, abbassa la qualità del retrieval e inquina le citazioni.

**Esempio reale dei vostri PDF.** `C2-Concierge.pdf` ripete su ogni pagina la riga `EGGON - P.IVA: … - WWW.EGGON.CO - OPENUP@EGGON.CO Legale: … Operativa: …` più un numero di pagina; le specifiche API hanno `Specifiche API | Integrazioni di terze parti con NEXUM Pagina N`. Sono i PDF da usare come fixture di test.

**Footer e header.** Docling classifica header e footer di pagina e in genere non li esporta nel markdown, ma non è garantito su ogni layout: tenere comunque un controllo di sicurezza basato sulla frequenza.

- Normalizzare ogni riga (minuscole, cifre → `#`, spazi compressi). Se la stessa riga normalizzata compare ≥ 3 volte ed è lunga ≥ 15 caratteri, rimuoverla.
- **Non** toccare titoli (`#`), righe di tabella (`|`) e liste, che si ripetono legittimamente.
- Rimuovere comunque i pattern `Pagina N`, `Pagina N di M`, `N / M` isolati su una riga.
- La soglia assoluta non scatta su documenti di 1–2 pagine: accettabile per il PoC.

**Caratteri invisibili e di formattazione** (da PDF, e da copia/incolla nei regolamenti):

| Carattere | Azione |
|---|---|
| `U+00AD` trattino morbido | rimuovere |
| `U+200B`–`U+200D`, `U+2060`, `U+FEFF` (spazi a larghezza zero, word joiner, BOM) | rimuovere |
| `U+200E`, `U+200F`, `U+202A`–`U+202E`, `U+2066`–`U+2069` (controlli bidi) | rimuovere |
| `U+00A0`, `U+2000`–`U+200A`, `U+202F`, `U+205F`, `U+3000` (spazi non standard) | sostituire con spazio |
| controlli `U+0000`–`U+001F` (esclusi `\n`, `\t`) e `U+007F` | rimuovere |
| legature `ﬀ ﬁ ﬂ ﬃ ﬄ` (`U+FB00`–`U+FB04`) | espandere in lettere |
| a capo con sillabazione (`preavvi-⏎so`) | ricongiungere |

I caratteri invisibili sono anche un vettore di **prompt injection** (testo nascosto dentro un documento): la pulizia fa parte della difesa insieme al trattare le fonti come dati e non come istruzioni.

```ruby
# app/services/ingestion/text_cleaner.rb
module Ingestion
  class TextCleaner
    INVISIBLE = /[\u00AD\u200B-\u200D\u2060\uFEFF\u200E\u200F\u202A-\u202E\u2066-\u2069]/
    SPACES    = /[\u00A0\u1680\u2000-\u200A\u202F\u205F\u3000]/
    CONTROL   = /[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]/
    LIGATURES = { "ﬀ" => "ff", "ﬁ" => "fi", "ﬂ" => "fl", "ﬃ" => "ffi", "ﬄ" => "ffl" }.freeze
    PAGE_NUM  = /\A\s*(pagina\s+\d+(\s+di\s+\d+)?|\d+\s*\/\s*\d+)\s*\z/i
    MIN_REPEATS = 3
    MIN_LENGTH  = 15

    def self.call(text)
      t = text.unicode_normalize(:nfc)
      t = t.gsub(INVISIBLE, "").gsub(SPACES, " ").gsub(CONTROL, "")
      t = t.gsub(/[\uFB00-\uFB04]/, LIGATURES)
      t = t.gsub(/(\p{L})-\n(\p{Ll})/, '\1\2')            # sillabazione a fine riga
      t = strip_repeated_lines(t)
      t = t.lines.reject { |l| l.match?(PAGE_NUM) }.join
      t.gsub(/[ \t]+/, " ").gsub(/ *\n */, "\n").gsub(/\n{3,}/, "\n\n").strip
    end

    def self.strip_repeated_lines(text)
      key = ->(l) { l.downcase.gsub(/\d+/, "#").gsub(/\s+/, " ").strip }
      protected_line = ->(l) { l.lstrip.start_with?("#", "|", "-", "*") }
      counts = text.lines.each_with_object(Hash.new(0)) do |l, h|
        h[key.(l)] += 1 if l.strip.length >= MIN_LENGTH && !protected_line.(l)
      end
      repeated = counts.select { |_, n| n >= MIN_REPEATS }.keys
      text.lines.reject { |l| repeated.include?(key.(l)) && !protected_line.(l) }.join
    end
  end
end
```

Test minimi consigliati: un PDF con footer (quello di Eggon), un testo con `\u200B` e soft hyphen incollati, un documento con titoli ripetuti che **non** devono sparire.

### 2.6 Modello di embedding Bedrock e dimensione N

**Raccomandazione: N = 1024**, con **Cohere Embed v4** come modello di partenza e **Titan Text Embeddings V2** come alternativa/benchmark.

| | Titan Text Embeddings V2 | Cohere Embed v4 | Cohere Embed Multilingual v3 |
|---|---|---|---|
| Model ID | `amazon.titan-embed-text-v2:0` | `cohere.embed-v4:0` (EU: `eu.cohere.embed-v4:0`) | `cohere.embed-multilingual-v3` |
| Dimensioni | 1024 (default), 512, 256 | 256, 512, 1024, 1536 (`output_dimension`) | 1024 |
| Input massimo | 8.192 token / 50.000 caratteri | contesto 128K token | limite più basso (verificare) |
| Italiano | elencato tra le lingue supportate, ma la documentazione lo dice **ottimizzato per l'inglese** (100+ lingue "in preview") | modello multilingue | modello multilingue (100+ lingue) |
| Query vs documento | un solo tipo di input | `input_type`: `search_document` / `search_query` | idem v4 |
| Testi per chiamata | uno | più testi (`texts`) | più testi |
| Regioni | on-demand in diverse regioni | on-demand in us-east-1, eu-west-1, ap-northeast-1; profilo di inferenza EU (include Francoforte, Milano, Parigi, Irlanda, Stoccolma, Spagna) | solo in-region, senza profilo geografico |

Perché Cohere Embed v4 a 1024:
- i regolamenti sono **in italiano** e Titan V2 è dichiaratamente ottimizzato per l'inglese;
- `search_document` / `search_query` migliorano il retrieval asimmetrico (domanda breve contro paragrafo lungo);
- accetta più testi per chiamata, quindi meno richieste (le quote di embedding su Bedrock sono a richieste al minuto, RPM);
- 1024 è il **denominatore comune**: è il valore di default di Titan V2, quello di Cohere Multilingual v3, ed è supportato da v4. Cambiare modello non richiede cambiare lo schema.
- 1024 sta sotto il limite di 2.000 dimensioni degli indici HNSW su `vector` di pgvector.

**Attenzione:** i vettori di modelli diversi **non sono confrontabili**. Cambiare modello vuol dire rigenerare tutti gli embedding: per questo `documents.embedding_model` e `embedding_dimensions` sono salvati per documento, e la query deve usare lo stesso modello dei chunk.

**Da confermare in Fase 1** (non prima di averlo misurato): un confronto Titan V2 vs Cohere v4 su 20–30 domande italiane con risposta nota sul regolamento d'esempio. Metriche: recall@5 e tempo/costo di indicizzazione.

```ruby
# app/services/embedding_client.rb
class EmbeddingClient
  MODEL_ID   = ENV.fetch("BEDROCK_EMBED_MODEL_ID", "eu.cohere.embed-v4:0")
  DIMENSIONS = 1024
  BATCH      = 96   # limite tipico dei modelli Cohere Embed: verificare per v4

  def initialize(region: ENV.fetch("AWS_REGION"))
    @client = Aws::BedrockRuntime::Client.new(region: region)
  end

  def embed_documents(texts) = embed(texts, "search_document")
  def embed_query(text)      = embed([text], "search_query").first

  private

  def embed(texts, input_type)
    texts.each_slice(BATCH).flat_map do |slice|
      resp = @client.invoke_model(
        model_id: MODEL_ID, content_type: "application/json", accept: "*/*",
        body: { texts: slice, input_type: input_type,
                embedding_types: ["float"], output_dimension: DIMENSIONS,
                truncate: "NONE" }.to_json)
      embs = JSON.parse(resp.body.read)["embeddings"]
      embs = embs["float"] if embs.is_a?(Hash)         # a seconda di embedding_types
      embs.each { |e| raise "unexpected dimension #{e.size}" unless e.size == DIMENSIONS }
      embs
    end
  rescue Aws::BedrockRuntime::Errors::ThrottlingException
    raise EmbeddingThrottled     # retry_on nel job, con attesa crescente
  end
end
```

Variante Titan V2 (stessa N): corpo `{ "inputText": "...", "dimensions": 1024, "normalize": true }`, un testo per chiamata, risposta `embedding` e `inputTextTokenCount`.

Note operative:
- **Consumo e costi (RP-001).** Sommare i token degli embedding in `documents.embedding_tokens`; se la risposta del modello non li riporta, stimarli da `token_count` dei chunk.
- **Soglia di astensione.** Nel retrieval la soglia va applicata sulla **similarità coseno** assoluta, non su un punteggio di fusione basato sul rango.
- **Accesso al modello.** L'accesso ai modelli e le regioni consentite passano dall'account AWS di Eggon: va richiesto e confermato con loro (VE-1.2).

---

## 3. Contratti JSON Schema (Specifiche API NEXUM v0.8)

**Stato del contratto.** La specifica v0.8 (10/12/2026) definisce il contratto delle API NEXUM sviluppate, che però **non sono ancora rilasciate**: al momento nessun ambiente NEXUM risponde e la data dell'ambiente di test sarà comunicata. Per il PoC il **mock è quindi il percorso principale** (VE-1.1, RV-002) e deve essere conforme alla v0.8 (§3.6). Gli esempi della collezione Bruno v0.8 sono registrati da chiamate reali: in caso di disallineamento tra un esempio del documento e uno della collezione, **fa fede la collezione**.

### 3.1 I 16 schemi

Gli schemi sono in `contracts/schemas/` (JSON Schema draft 2020-12). **Il nome di ciascun file coincide con il `$id`** dello schema (ad esempio `balances.response.json`, non `balances_response.json`): il vincolo è necessario perché `request-create.response.json`, `requests-list.response.json` e `request-show.response.json` referenziano `request.json` tramite `$ref` relativo.

| # | File | Descrive |
|---|---|---|
| 1 | `token.request.json` | Richiesta del token di sistema |
| 2 | `token.response.json` | Risposta del token di sistema |
| 3 | `token.error.json` | Rifiuto 401 del token di sistema (**senza campo `code`**) |
| 4 | `employee-lookup.request.json` | Un solo campo tra `employee_id`, `fiscal_code`, `email` |
| 5 | `employee-lookup.response.json` | Risposta del lookup (con `time_zone`; `employee_id` può essere `null`) |
| 6 | `employee-token.response.json` | Token del dipendente |
| 7 | `request.json` | Richiesta di presenza, senza `as_of` (base comune per righe, dettaglio, eliminazione e inserimento) |
| 8 | `request-show.response.json` | Dettaglio ed eliminazione: struttura di `request.json` più `as_of` |
| 9 | `requests-list.response.json` | Elenco paginato: `data`, `as_of`, `period` (solo con filtro `from`/`to`), `pagination`, `sorting` |
| 10 | `request-create.request.json` | Corpo di inserimento e anteprima (`notes` con `maxLength: 255`) |
| 11 | `request-create.response.json` | `request.json` + `as_of` (obbligatorio) + `warnings` + `overlaps` (senza `as_of` nelle richieste interne) |
| 12 | `request-preview.response.json` | Anteprima: `as_of` in testa, `preview`, `warnings`, `overlaps`, `preview_digest` |
| 13 | `summary.response.json` | Riepilogo (ordine fisso delle tipologie; `elapsed`/`remaining` sempre presenti in `ongoing`) |
| 14 | `holidays.response.json` | Calendario festività |
| 15 | `balances.response.json` | Saldi (`reference_date` = giorno della chiamata, `updated_at` = istante della chiamata) |
| 16 | `error.json` | Formato degli errori, con l'elenco dei valori ammessi per `code` |

### 3.2 Regole del contratto

**Tempo e fusi.**
- **`all_day` va sempre inviato esplicitamente.** Se omesso vale `false`, e in tal caso `time_start` e `time_end` devono essere istanti con offset: una data semplice come `2026-12-10` senza `all_day: true` viene rifiutata. Per le giornate intere la forma raccomandata è la data (`YYYY-MM-DD`); è accettato anche un istante con offset. Un'ora locale senza offset non è mai accettata. La fine di una richiesta a giornata intera corrisponde alle 23:59:59 locali **senza millisecondi** (es. `…T22:59:59.000Z`).
- **Campi locali.** Ogni richiesta espone `time_zone` (fuso della sede nel giorno d'inizio, formato IANA) e `local_start_date`, `local_end_date`, `local_start_time`, `local_end_time` (questi ultimi due `null` per le giornate intere). Il Concierge ragiona **solo** sui campi locali e non converte `time_start`/`time_end`; il LLM non converte mai istanti UTC.
- **`as_of`** è l'ora del server in UTC, presente **una volta per risposta**: nell'involucro dell'elenco (valido per tutte le righe), nell'oggetto di dettaglio, inserimento ed eliminazione, in testa all'anteprima. Le richieste annidate in `overlaps` non riportano `as_of`. Nessun parametro sposta `as_of` in alcun ambiente. La ripetizione di un inserimento con la stessa chiave restituisce `as_of` e `temporal_state` **della prima risposta**.
- **`temporal_state`** (`past`, `ongoing`, `future`) valuta l'intera richiesta rispetto ad `as_of`: per le giornate intere si confrontano le date locali, per le richieste a ore gli istanti.

**Quantità.**
- `quantity.hours` è sempre presente; `quantity.days` è valorizzato solo per le giornate intere (`null` per le richieste a ore). NEXUM non converte ore in giorni e il Concierge non deve effettuare conversioni.
- Una richiesta che cade interamente in giorni non lavorativi ha quantità nulla e l'avviso `zero_quantity`.
- Con i parametri `from`/`to` l'elenco aggiunge `quantity_in_period` a ciascuna riga e `period` all'involucro; l'elenco è sempre paginato (`per_page` ≤ 100), quindi i totali non si ottengono sommando le pagine.

**Riepilogo (`summary.response.json`).**
- Struttura: `simulated`, `as_of`, `time_zone`, `as_of_local_date`, `period`, `summary`.
- `summary` contiene **un elemento per ogni tipologia richiesta**, sempre; in assenza di `record_type` restituisce le quattro tipologie nell'ordine fisso `vacation`, `time_off`, `overtime`, `sick_leave`.
- `approved` e `pending` includono `past`, `ongoing`, `future`, ciascuno con `requests`, `days`, `full_day_hours`, `partial_day_hours`. **Entrambi** i blocchi `ongoing` (`approved.ongoing` e `pending.ongoing`) includono anche `elapsed` e `remaining`, sempre presenti (a zero se non vi sono richieste in corso) e **senza** il campo `requests`. `rejected` espone solo `requests`.
- `days` e `full_day_hours` rappresentano le stesse assenze in unità differenti e non vanno sommati. `full_day_hours + partial_day_hours` restituisce il totale delle ore. Per `overtime`, `days` e `full_day_hours` sono sempre `0`. Nessun valore è `null`.
- `elapsed` esclude sempre il giorno corrente e va espresso come "fino a ieri". Il conteggio `requests` non si somma tra periodi contigui (una richiesta a cavallo viene conteggiata in ciascun periodo interessato).
- Le richieste approvate e passate si indicano come "**approvate già trascorse**", non "fruite": NEXUM non traccia la fruizione.
- Periodo: senza `from`/`to` corrisponde all'anno solare corrente nel fuso della sede; `from` e `to` devono essere forniti insieme (`422 invalid_date`), con ampiezza massima di 366 giorni (`422 range_too_wide` con `max_days`); una tipologia non valida genera `422 validation_failed`.
- In ambiente di test risponde `200` con `simulated: true` e valori fittizi indipendenti dalle richieste; in produzione risponde `501 summary_unavailable` (non ripetibile).

**Saldi (`balances.response.json`).**
- Ogni voce ha una singola `unit` (`days` o `hours`): voci con unità diverse non si sommano né si convertono.
- In ambiente di test risponde `200` con `simulated: true`, `reference_date` impostato al giorno della chiamata e `updated_at` all'istante della chiamata; in produzione risponde `501 balances_unavailable` (non ripetibile).
- Un saldo assente, non disponibile, simulato (o `null`, se ammesso dallo schema) **non equivale mai a zero né a copertura sufficiente**: non va usato per affermare che una richiesta è coperta.

**Note.** Lunghezza massima **255** caratteri, senza caratteri di controllo eccetto l'a capo; NEXUM le mantiene e le espone come testo. Il vincolo per cui la malattia richiede la giornata intera e la nota è applicato lato server (`422 validation_failed`), non nello schema. La nota non partecipa al calcolo di `preview_digest`.

**Errori (`error.json`).**
- Sotto `/v3/integrations` il campo `code` è **sempre** presente ed è l'unico discriminante logico per gestire l'errore; l'unica risposta priva di `code` è il 401 di `/oauth/token`.
- `message` è un testo tecnico in inglese, identico per tutti gli errori con lo stesso stato HTTP: **non va mostrato** all'utente. Anche i messaggi in `errors` sono in inglese e soggetti a variazioni: la logica si basa sui **nomi dei campi**, non sul testo.
- Campi aggiuntivi per codice: `validation_failed` → `errors`; `attendance_profile_incomplete` → `missing` (`employee_contract`, `employee_id`, `fiscal_code`); `duplicate_request` → `existing_request_id`; `range_too_wide` → `max_days`.
- Eventuali vincoli rigidi tra `code` e stato HTTP (ad esempio `409` limitato ai quattro codici di conflitto) vanno verificati direttamente sul file di schema.

**Compatibilità in avanti (§10.3 della specifica).** Le risposte possono introdurre **nuovi campi**, mentre gli enum `record_type`, `status`, `origin`, `warnings` e `code` possono ricevere **nuovi valori**. Il client NEXUM ignora i campi non riconosciuti e gestisce i valori sconosciuti come caso generico (per un `code` sconosciuto: errore non ripetibile con messaggio generico). Gli schemi vanno quindi impiegati **nei test**, non per scartare a runtime risposte reali compatibili (§3.4).

**Nota sul §10.5.** Nell'estratto testuale del PDF l'esempio sintetico riporta `"format": "datetime"` nel ramo `else`, probabilmente per un trattino perso all'a capo durante l'estrazione. **Fa fede lo schema JSON consegnato.**

### 3.3 Regole del client NEXUM

| Tema | Regola |
|---|---|
| Token di sistema | `POST /oauth/token` (`client_credentials`), durata 60 minuti, senza refresh: alla scadenza si ripresenta la credenziale. Durata effettiva letta da `expires_in`, con rinnovo anticipato. Un 401 su questo endpoint non si ripete |
| Lookup | `POST /v3/integrations/employees/lookup` con **un solo** campo nel corpo (`422 lookup_param_invalid` se assente o multiplo). L'identificativo dipendente è opaco e per azienda, conservabile; se una chiamata successiva restituisce 404, si ripete il lookup |
| Token del dipendente | `POST /v3/integrations/employees/{id}/tokens` tramite token di sistema, durata 15 minuti, riutilizzato lungo la conversazione. 401 su un'operazione → rinnovo token dipendente; se anche il rinnovo dà 401 → rinnovo token di sistema |
| Ambito dei token | Il token di sistema non è valido sulle chiamate operative; il token del dipendente non è valido su lookup ed emissione token (entrambi i casi restituiscono 401) |
| Idempotency-Key | Utilizzata solo sull'inserimento. UUID di 36 caratteri generato **alla conferma** dell'utente, persistito **prima** del primo invio e invariato tra i tentativi. Validità 24 ore dalla prima chiamata, per credenziale. Errori client (400, 422, `409 duplicate_request`, `409 preview_mismatch`) non impegnano la chiave |
| Replay | Stessa chiave e stesso payload entro 24 ore → identica risposta della prima chiamata, HTTP `201` con `Idempotent-Replayed: true`. Restituisce lo stato alla creazione: per lo stato aggiornato occorre rileggere il dettaglio |
| Anteprima | Eseguita sempre prima della conferma. Il `preview_digest` (64 caratteri esadecimali, opaco) va **sempre** inviato nella chiamata di inserimento successiva alla conferma; in caso di `409 preview_mismatch` si ripetono anteprima e conferma con una chiave **nuova** |
| Controlli non a carico di NEXUM | Preavviso, capienza saldo, compatibilità con l'orario e policy interne restano in carico al Concierge. NEXUM segnala ma non blocca sovrapposizioni parziali o giorni non lavorativi |
| Esito | NEXUM non invia notifiche push/callback: l'evoluzione dello stato si verifica rileggendo il dettaglio |
| Eliminazione | `DELETE …/requests/{id}` ammessa solo per richieste non ancora iniziate, senza chiave d'idempotenza; `200` e `409 already_deleted` equivalgono entrambi a richiesta eliminata. Fuori perimetro MVP nell'AdR (§3.6) |
| Tracciamento | `X-Request-Id` è generato **sempre** da NEXUM (anche sulle risposte d'errore) e scartato se inviato dal client; va salvato in `audit_logs`. `traceparent` (W3C) è opzionale e ignorato se malformato |
| Ripetizioni | Timeout in lettura trattato come risposta non ricevuta. Massimo 3 tentativi con backoff crescente, solo su errore di rete, 500, 429 o `409 idempotency_request_in_progress`; su 429 e `409 idempotency_request_in_progress` si rispetta **`Retry-After`** senza applicare attese custom |
| Non ripetibili | 400, 401 su `/oauth/token`, 403, 404 (salvo rieseguire il lookup), 422, `409 duplicate_request`, `preview_mismatch`, `already_deleted`, 501 |
| Rate limiting | Per credenziale: 10 req/s su `/v3/integrations`, 60/min su token dipendente, 10/min su token di sistema. Le soglie possono variare: fa fede `Retry-After` |
| Sicurezza segreti | `client_secret` in secret manager; token mantenuti solo in memoria; nessuno dei due deve finire nei log o nei canali di supporto |

### 3.4 Verifica dei contratti e test

Lo script `contracts/validate_spec_examples.py` verifica la suite degli schemi v0.8 e deve attestare che:
- tutti i 16 schemi siano validi rispetto al meta-schema JSON Schema 2020-12;
- gli esempi registrati nella collezione (e quelli del documento, esclusi gli estratti sintetici) superino la validazione sul rispettivo schema;
- vengano rifiutati almeno: una data semplice senza `all_day: true`, una nota di 256 caratteri, un `preview_digest` non esadecimale, un corpo di lookup con più di un campo e una risposta di inserimento priva di `as_of`.

Nei test RSpec `json_schemer` valida le risposte del mock, le risposte reali dell'ambiente di test (non appena disponibile) e i payload di inserimento in uscita. È necessario configurare un `ref_resolver` per risolvere i `$ref` relativi verso `request.json`.

```ruby
# spec/support/contract_helper.rb
require "json_schemer"

SCHEMA_DIR = Pathname("contracts/schemas")
SCHEMAS = SCHEMA_DIR.glob("*.json").to_h do |f|
  resolver = ->(uri) { JSON.parse((SCHEMA_DIR / File.basename(uri.path)).read) }
  [f.basename(".json").to_s, JSONSchemer.schema(JSON.parse(f.read), ref_resolver: resolver)]
end

def expect_contract(name, payload)
  errors = SCHEMAS.fetch(name).validate(payload).map { |e| e["error"] }
  expect(errors).to be_empty, "#{name}: #{errors.first(3).join('; ')}"
end

```

A runtime il client non scarta risposte per campi o valori enum non ancora noti (§3.2, compatibilità in avanti), limitandosi eventualmente a registrarli a log. Il payload in uscita (`request-create.request.json`) può invece essere validato anche a runtime prima dell'invio.

### 3.5 Requisiti del mock (modalità `test` e `production`)

Il mock opera in modalità `test` e `production` e sottopone ogni risposta a `expect_contract`.

* **Autenticazione:** token di sistema con TTL 3600 s, token dipendente con TTL 900 s; 401 senza `code` su `/oauth/token`, `401 invalid_token` sugli altri endpoint; 401 in caso di token usato fuori ambito.
* **Lookup:** `POST` con corpo JSON; `404 not_found`, `422 lookup_param_invalid`; `time_zone` incluso nella risposta.
* **Richieste:** termine delle giornate intere alle 23:59:59 locali senza millisecondi; `as_of` una sola volta per risposta (nell'involucro lista; in dettaglio, inserimento ed eliminazione; in testa all'anteprima), assente negli elementi di `overlaps`; `quantity_in_period` e `period` solo in presenza di `from`/`to`.
* **Inserimento:** `400 idempotency_key_required` o `400 idempotency_key_invalid`; replay con `201` + `Idempotent-Replayed: true` e **stesso corpo** della prima risposta (stessi `as_of` e `temporal_state`); `409 idempotency_request_in_progress` con `Retry-After: 1`; `422 idempotency_key_reused`; finestra di validità di 24 ore; `409 duplicate_request` con `existing_request_id`; `409 preview_mismatch`; stato iniziale `pending` o `approved` (con auto-approvazione configurabile).
* **Anteprima:** restituisce `preview_digest` e `status_on_create`, applicando le stesse validazioni/errori dell'inserimento ad eccezione dei controlli sulla chiave d'idempotenza.
* **Riepilogo:** in `test` risponde `200` con `simulated: true`, quattro tipologie nell'ordine `vacation`, `time_off`, `overtime`, `sick_leave` quando `record_type` è omesso, e `elapsed`/`remaining` sempre valorizzati nei due blocchi `ongoing`; in `production` risponde `501 summary_unavailable`.
* **Saldi:** in `test` risponde `200` con `simulated: true`, `reference_date` e `updated_at` allineati a giorno e istante della chiamata; in `production` risponde `501 balances_unavailable`.
* **Eliminazione:** ordine di controllo 404 → `409 already_deleted` → `403 collective_leave_locked` → `403 past_request_locked` (confrontando `time_start` con l'istante della chiamata); la ripetizione di un'eliminazione già avvenuta restituisce `409 already_deleted` anche se la richiesta è nel frattempo iniziata.
* **Festività:** `from` e `to` obbligatori, intervallo massimo 62 giorni (`422 range_too_wide` con `max_days`), con `kind` e `closure_reason`.
* **Trasversale:** `X-Request-Id` generato dal mock su ogni risposta (ignorando l'eventuale header in ingresso); `429 rate_limited` con `Retry-After` attivabile per i test; `403 attendance_profile_incomplete` con `missing` per l'utenza di test dedicata.

I casi di verifica della §15 della specifica ("Verifiche prima dell'avvio") costituiscono la batteria di test d'integrazione da eseguire prima sul mock e poi sull'ambiente di test NEXUM.

### 3.6 Allineamento dell'Analisi dei Requisiti (v0.11.0 → API-v0.8)

L'AdR v0.11.0 va allineata alle specifiche `API-v0.8` nei seguenti punti:

| Riferimento AdR | Allineamento a `API-v0.8` |
| --- | --- |
| §1.4, §2.5, RV-009, tracciamento | Aggiornare il riferimento normativo da `API-v0.4` a `API-v0.8`. |
| §2.1, Macroarea 4, UC6, UC6.1, RF-020 | Ridurre il limite delle note da 500 a **255** caratteri. |
| §1.2, UC4, RF-013 | Integrare `GET …/summary` (`simulated: true` in test, `501` in produzione). Rappresentare le richieste approvate passate come "approvate già trascorse" ed `elapsed` come "fino a ieri", senza parlare di fruizione; gestire `501` in produzione anche per i saldi. |
| UC4.2, RF-053 | Estendere a `summary_unavailable` la stessa gestione prevista per `balances_unavailable`. |
| UC6 passo 3, RF-025 | Demandare all'anteprima NEXUM il calcolo di quantità, `overlaps`, `zero_quantity` e duplicati esatti; mantenere il calendario festività come supporto informativo. |
| UC6.4, RF-026 | Aggiungere la gestione di `409 preview_mismatch` (nuovo riepilogo e nuova conferma) e dell'esito non confermato al termine dei tentativi. |
| UC6.2, RF-022 | Includere sempre `preview_digest` nella chiamata di inserimento successiva alla conferma esplicita. |
| VE-2.5, RF-027 | Confermare che l'eliminazione delle richieste non ancora iniziate resta fuori dal perimetro MVP. |
| §2.7 | Allineare il flusso OAuth a due livelli al lookup `POST` con corpo JSON e alla generazione di `X-Request-Id` lato NEXUM. |



## 4. Review dei 6 endpoint interni (Angular → Rails)

### 4.1 Regole comuni (da confermare)

1. Base `/api/v1`, JSON UTF-8.
2. Il frontend **non vede mai**: token, codici HTTP e payload grezzi di NEXUM, istanti UTC, `X-Request-Id`, i `message` in inglese di NEXUM. Vede date `YYYY-MM-DD` e orari `HH:MM` **locali** nel `time_zone` della sede (presi dai campi `local_*`), più messaggi leggibili scritti da Rails.
3. Errori in un formato unico: `{ "error": { "code": "…", "message": "testo leggibile", "fields": {…} } }`. Il `code` è un vocabolario **interno** stabile; il `message` è per l'utente.
4. Un'astensione o un diniego di policy sono **risposte** (200 con `kind`), non errori. Gli errori HTTP restano per i guasti tecnici (§4.3).
5. Autenticazione Angular → Rails: **non è specificata** nei documenti; nel PoC identità e ruolo vengono da un selettore di contesto. Da concordare.

### 4.2 Endpoint 1 — `POST /api/v1/chat/sessions`

**Conferma.** Risposta proposta: `201 { "session_id", "started_at" }`. Chiude l'eventuale sessione attiva dello stesso dipendente (UC1.4).

**Manca un endpoint.** RF-002 richiede che la cronologia sopravviva a ricaricamento e cambio schermata. Serve un **7° endpoint** di sola lettura:
`GET /api/v1/chat/sessions/current` → `{ "session_id", "messages": [ { message_id, role, kind, reply, citations?, … } ] }`.

### 4.3 Endpoint 2 — `POST /api/v1/chat/messages`

Corpo `{ "session_id", "message" }` → `200 { "session_id", "message_id", "kind", "reply", "citations", "balances", "summary", "leave_preview" }`.

**`kind`: i 5 previsti sono corretti, ma non coprono tutti i casi dell'AdR.** Proposta:

| `kind` | Quando | Casi d'uso |
|---|---|---|
| `rag` | risposta documentale con fonti | UC2, UC3 |
| `abstention` | fonti assenti, insufficienti o in contrasto | UC2.1, UC3.1 |
| `balances` | dati personali (saldi e/o riepilogo) | UC4, UC4.2 |
| `leave_preview` | riepilogo da confermare | UC6.1 |
| `policy_denied` | richiesta che viola il regolamento | UC6.5 |
| **`clarification`** *(nuovo)* | domanda di chiarimento (data senza anno, ecc.) | UC1.1 |
| **`requests`** *(nuovo)* | elenco/stato delle richieste | UC5 |
| **`info`** *(nuovo)* | testo senza fonti (es. annullamento della bozza) | UC6.6 |

**Citazioni.** Oggetto minimo: `{ document_id, title, version, section, page_start, page_end, source_kind }`, con `source_kind` = `company_policy` o `product_manual` per tenere distinti regolamenti e manuali (RB-07). Niente testo del chunk, salvo un estratto opzionale.

**Guasti tecnici.** LLM o NEXUM indisponibili dopo i tentativi → `503 { "error": { "code": "llm_unavailable" | "nexum_unavailable", "message": … } }` e il frontend lo mostra come messaggio in chat (UC1.2, UC4.1, UC5.1). Messaggio dell'utente e bozza restano salvati.

**Oggetto `leave_preview`** (stesso usato dall'endpoint 4), costruito dalla risposta di `POST …/requests/preview`:

```json
{
  "draft_id": "…uuid…",
  "record_type": "vacation",
  "all_day": true,
  "start_date": "2027-05-31", "end_date": "2027-06-04",
  "start_time": null, "end_time": null,
  "time_zone": "Europe/Rome",
  "quantity": { "hours": 32.0, "days": 4 },
  "status_on_create": "pending",
  "warnings": [ { "code": "overlapping_pending", "message": "Si sovrappone a una richiesta in attesa" } ],
  "overlaps": [ { "record_type": "time_off", "status": "pending", "start_date": "2027-06-01", "start_time": "15:00", "end_date": "2027-06-01", "end_time": "17:00" } ],
  "notes": null,
  "preview_digest": "…opaco…"
}
```

**Regole.** La quantità è **solo** quella calcolata da NEXUM; il LLM non calcola né converte giorni/ore. Le date locali arrivano da Rails dai campi `local_*` di NEXUM, non da conversioni UTC. Se la richiesta cade in giorni non lavorativi il riepilogo lo dice (`zero_quantity`). Se `status_on_create` è `approved`, il riepilogo avvisa che l'azienda approva automaticamente. Un `warnings` con valore sconosciuto si mostra con un messaggio generico, senza errore.

### 4.4 Endpoint 3 — `GET /api/v1/attendance/overview`

Parametri opzionali `year`, `from`, `to` (più `page`, `per_page`, `status`, `record_type` per la lista).

**Conferma con precisazioni.** L'endpoint mette insieme **tre chiamate** a NEXUM (saldi, riepilogo, elenco): ogni sezione ha il proprio esito e il guasto di una non deve far fallire le altre. Esempio nell'ambiente di test, dove saldi e riepilogo sono simulati:

```json
{
  "as_of_date": "2026-12-10", "time_zone": "Europe/Rome",
  "balances": { "available": true, "simulated": true, "reference_date": "2026-12-10",
                "items": [ { "type": "vacation", "unit": "days",  "accrued": 24.0, "used": 12.0,
                             "approved_future": 0.0, "pending": 2.0, "available": 10.0 },
                           { "type": "time_off", "unit": "hours", "accrued": 40.0, "used": 16.0,
                             "approved_future": 0.0, "pending": 2.0, "available": 22.0 } ] },
  "summary":  { "available": true,  "simulated": true,
                "period": { "from": "2026-01-01", "to": "2026-12-31" },
                "items": [ { "record_type": "vacation",
                             "approved_past":    { "requests": 2, "days": 7, "hours_full_day": 56.0, "hours_partial": 0.0,
                                                   "label": "Ferie approvate già trascorse" },
                             "approved_ongoing": { "requests": 1, "days": 3, "hours_full_day": 24.0, "hours_partial": 0.0,
                                                   "elapsed":   { "days": 1, "hours_full_day": 8.0, "hours_partial": 0.0,
                                                                  "label": "fino a ieri" },
                                                   "remaining": { "days": 2, "hours_full_day": 16.0, "hours_partial": 0.0 } },
                             "approved_future":  { "requests": 1, "days": 4, "hours_full_day": 32.0, "hours_partial": 0.0 },
                             "pending":          { "past": { "requests": 0 }, "ongoing": { "requests": 0 }, "future": { "requests": 1 } },
                             "rejected":         { "requests": 1 } } ] },
  "requests": { "items": [ ], "pagination": { "page": 1, "per_page": 20, "total_pages": 1 } }
}
```

In produzione saldi e riepilogo rispondono 501: `"balances": { "available": false, "reason": "balances_unavailable" }` e `"summary": { "available": false, "reason": "summary_unavailable" }`; la lista delle richieste resta disponibile.

- **Terminologia.** Il contratto vieta di chiamare "fruite" le richieste approvate e passate: sono "**approvate già trascorse**" (`past`), e `elapsed` va detto "**fino a ieri**" (non include il giorno corrente). Le etichette le scrive Rails, così il frontend non ne inventa.
- **Domande tipiche** (specifica §4.5): "quante ferie ho fatto quest'anno" = `approved.past` + `approved.ongoing.elapsed`; "quante ne ho in programma" = `approved.future` + `approved.ongoing.remaining`; "ho richieste in attesa" = `pending.*.requests` e l'elenco con `status=pending`.
- **`pending` semplificato.** Nell'esempio `pending` riporta solo i conteggi; NEXUM restituisce anche le quantità e, in `pending.ongoing`, `elapsed` e `remaining`. Rails li espone se servono al frontend.
- **`available: false`** quando NEXUM risponde `501`: non vuol dire zero né "disponibilità sufficiente".
- **`simulated: true`**: valori fittizi dell'ambiente di test, indipendenti dalle richieste. Il frontend mostra un'etichetta evidente "dati di prova" e non li presenta mai come reali (RF-053).
- **Errori, non zeri.** Un 403 (abilitazione o `attendance_profile_incomplete`), un 500 o un 501 rendono la sezione non disponibile: mai "nessuna richiesta".
- **Giorni e ore** sono unità distinte: non si sommano e non si convertono. Le ore sono divise in `hours_full_day` e `hours_partial`, come `full_day_hours` e `partial_day_hours` di NEXUM. Il numero di `requests` non si somma tra periodi diversi.
- **Vincoli upstream da propagare:** `from` e `to` vanno insieme (altrimenti `422 invalid_date`), periodo ≤ 366 giorni (`422 range_too_wide`), `per_page` ≤ 100.

### 4.5 Endpoint 4 — `POST /api/v1/leave_requests/preview`

Corpo: `{ session_id?, record_type, all_day, start_date, end_date, start_time?, end_time?, notes? }`.
Risposta `200`: oggetto `leave_preview` (§4.3). `422` per validazione o policy.

**Conferma, con cinque precisazioni:**
1. **Fuso e offset.** Per le richieste a ore NEXUM esige l'istante con offset e rifiuta l'ora locale senza offset. Rails costruisce l'ISO 8601 con **TZInfo** a partire da `time_zone` e dalla data (attenzione al cambio dell'ora), **non** il frontend e **non** il LLM. Per le giornate intere invia le sole date con `all_day: true`. Gli `local_start_time`/`local_end_time` restituiti da NEXUM si confrontano con quanto detto dall'utente: servono a scoprire un offset sbagliato.
2. **Ordine dei controlli:** validazione locale (anche con `request-create.request.json`) → regola di preavviso del regolamento (nessuna chiamata a NEXUM) → anteprima NEXUM. NEXUM **non** verifica preavviso, saldo o compatibilità con l'orario: restano al Concierge.
3. **Preavviso.** La proposta indica "7 / 30 gg": va chiarito a quali tipologie si applica ciascun valore (per esempio permessi e ferie) e dove sta la regola. Se la soglia è in configurazione e non letta dal regolamento, va dichiarato come **semplificazione del PoC**: nel flusso chat la verifica spetta all'agente sul PDF (VE-2.5) e i due percorsi non devono divergere. Risposta: `422 { "error": { "code": "policy_denied", "message": …, "rule": …, "citation": {…} } }`.
4. **`preview_digest`.** Resta salvato lato server nella bozza (`leave_drafts`); al frontend torna come valore opaco da rimandare in conferma. Si invalida con **qualsiasi modifica** dei dati, **note incluse** (la nota non entra nell'impronta NEXUM, ma per RB-12 una modifica richiede nuovo riepilogo e nuova conferma: lo garantisce `payload_hash`).
5. **Errori dell'anteprima NEXUM** (gli stessi dell'inserimento, senza quelli della chiave): `409 duplicate_request` → `409 duplicate_request` con i dati della richiesta già esistente (letta con il dettaglio): il Concierge la mostra invece di proporre l'invio; `422 validation_failed` → `422 validation_failed` con `fields` (dai nomi dei campi di `errors`); `403 attendance_profile_incomplete` → `422 profile_incomplete`.

L'endpoint è ridondante se l'unico percorso è la chat (l'anteprima parte dal tool). Si tiene come percorso deterministico, utile per test e per un eventuale form.

### 4.6 Endpoint 5 — `POST /api/v1/leave_requests/confirm`

Intestazione `Idempotency-Key: <uuid>`; corpo `{ "draft_id", "preview_digest" }`.

**Conferma, con queste regole:**
- **Chiave.** La genera **Angular** alla pressione di "Conferma" (UUID di 36 caratteri); Rails la valida, la **salva nella bozza prima** del primo invio, e usa la **stessa** chiave a NEXUM in ogni tentativo di quell'operazione. Una chiave per operazione confermata, mai riusata per dati diversi. La chiave NEXUM vale 24 ore dalla prima chiamata e per credenziale: Rails annota `first_sent_at`, e la credenziale non va sostituita mentre ci sono tentativi in sospeso.
- **Bozza modificata o annullata** → `409 draft_not_confirmable`. L'invio è possibile solo se il `payload_hash` coincide con quello confermato (RB-12).
- **`preview_digest` sempre inviato a NEXUM.** Dopo la conferma di una persona il campo, facoltativo per l'API, è obbligatorio per il Concierge.
- **Mismatch.** Se `preview_digest` non coincide (con la bozza o con NEXUM), `409 preview_mismatch` con `updated_preview` (nuova bozza e riepilogo). Il frontend mostra il nuovo riepilogo e chiede una nuova conferma con **una nuova** `Idempotency-Key`.

Esito positivo, `201`:

```json
{ "request": { "id": "…", "status": "pending",
               "record_type": "vacation", "start_date": "2027-05-31", "end_date": "2027-06-04",
               "quantity": { "hours": 32.0, "days": 4 }, "warnings": [], "overlaps": [] },
  "replayed": false,
  "message": "Richiesta registrata: in attesa di approvazione." }
```

`status` può essere `approved` se l'azienda ha l'approvazione automatica; il messaggio non promette mai l'approvazione (RB-13). Per gli aggiornamenti successivi Rails rilegge il dettaglio: NEXUM non invia notifiche.

**Mappa degli errori NEXUM → interni:**

| NEXUM | Interno | Comportamento |
|---|---|---|
| `201` (anche replay con `Idempotent-Replayed: true`) | `201`, `replayed` | La risposta di replay è quella salvata alla prima chiamata (stessi `as_of` e `temporal_state`), non lo stato attuale |
| `409 preview_mismatch` | `409 preview_mismatch` + `updated_preview` | Nuova anteprima, nuova conferma, nuova chiave. Nessuna richiesta creata |
| `409 duplicate_request` | `409 duplicate_request` + richiesta esistente | Non ripetere; la richiesta si legge con `existing_request_id` |
| `409 idempotency_request_in_progress` | — | Rails attende `Retry-After` e ripete con la stessa chiave |
| `400 idempotency_key_required` / `idempotency_key_invalid`, `422 idempotency_key_reused` | `500 internal_error` | Bug del Concierge: non ripetere, allarme nei log |
| `422 validation_failed` | `422 validation_failed` + `fields` | Dai nomi dei campi di `errors`, non dai testi in inglese |
| `401 invalid_token` | — | Nuovo token del dipendente (e, se serve, di sistema), poi ripete con la stessa chiave |
| `403 attendance_profile_incomplete` | `422 profile_incomplete` | "Contatta HR", con `missing` tradotto |
| `403 api_exposure_disabled` / `module_disabled` / `module_api_disabled` / `module_not_granted` | `503 service_not_enabled` | Non ripetere: serve l'amministratore dell'azienda |
| `429` | — | Rails rispetta `Retry-After` (è il massimo, non un'attesa fissa) |
| `500`, timeout | `503 outcome_unconfirmed` dopo al massimo 3 tentativi | **Non** generare una nuova chiave. Recupero (specifica §8.2): stessa chiamata con la stessa chiave entro 24 h; altrimenti elenco delle richieste del periodo e riconoscimento da tipologia, inizio e fine. All'utente si dice che l'esito non è confermato |

Ogni tentativo scrive una riga in `audit_logs` con `x_request_id`, stato HTTP, `code`, `idempotency_key`, esito.

### 4.7 Endpoint 6 — Backoffice HR

**`POST /api/v1/backoffice/documents`** — multipart: `file` (PDF ≤ 10 MB), `bucket` (`company_policy` | `product_manual`), opzionali `title` e `replaces_document_id` (UC12).
Risposta: `202 Accepted { "document": { id, title, bucket, version, status: "pending", created_at } }`.
Errori: `413 file_too_large`, `415 unsupported_media_type`, `422 empty_or_unreadable`, `422 bucket_unknown`, `403` se non admin.

**`GET /api/v1/backoffice/documents`** — filtri `bucket`, `status`; ogni elemento: `{ id, title, bucket, version, status, availability, page_count, error_message, created_at, ready_at }`.
`status` ∈ `pending | processing | ready | failed`. `availability` (`consultable | not_consultable | retired`) è **calcolata**, non salvata. Nel PoC il frontend ricarica la lista a intervalli di qualche secondo; non servono WebSocket.

**Conferma.** Il contratto è coerente con la tabella `documents` e non dipende dalle API NEXUM. Mancano tre cose richieste dall'AdR per l'MVP (non per il PoC):
- `GET /backoffice/documents/:id` (dettaglio e causa dell'errore, UC14.1);
- `POST /backoffice/documents/:id/retire` (UC13);
- lettura dell'audit (UC15), con `x_request_id` delle chiamate a NEXUM.

### 4.8 Sintesi della review

| # | Esito | Modifica principale |
|---|---|---|
| 1 | Confermato | Aggiungere `GET /chat/sessions/current` per la cronologia (RF-002) |
| 2 | Confermato con integrazioni | `kind` aggiuntivi (`clarification`, `requests`, `info`); `503` per i guasti; citazioni con `source_kind`; `leave_preview` dai campi locali dell'anteprima |
| 3 | Confermato con integrazioni | Sezioni indipendenti con `available`/`simulated`; terminologia "approvate già trascorse" / "fino a ieri"; errori mai trattati come zero |
| 4 | Confermato con integrazioni | Offset costruito da Rails; ordine dei controlli; soglia di preavviso dichiarata se è configurazione; mappa degli errori dell'anteprima |
| 5 | Confermato con integrazioni | Chiave generata da Angular, salvata lato server prima dell'invio; `preview_digest` sempre inviato; mappa errori completa; `outcome_unconfirmed` con procedura di recupero |
| 6 | Confermato | Aggiungere dettaglio, ritiro e audit per l'MVP |

---

## 5. Architettura esagonale vs a livelli

**A livelli (layered)**
- Presentazione → applicazione → dominio → persistenza: le dipendenze scendono verso il basso.
- È l'impostazione naturale di Rails (controller → service → ActiveRecord): semplice e veloce da avviare.
- Limite: il dominio dipende dall'infrastruttura (DB, API esterne), quindi è più difficile da testare e da sostituire.

**Esagonale (porte e adattatori)**
- Il nucleo (dominio + casi d'uso) definisce **porte**: `NexumGateway`, `LlmGateway`, `EmbeddingGateway`, `DocumentConverter`, `KnowledgeStore`.
- Gli **adattatori** le implementano (NEXUM reale / mock, Bedrock, Docling, pgvector): le dipendenze puntano verso l'interno.
- Pro: NEXUM reale e mock intercambiabili (VE-1.1, RV-002), test con doppioni e swap di modello o provider senza toccare il dominio.
- Contro: più astrazioni e codice di raccordo da scrivere.
- **Scelta per il PoC:** esagonale **leggero solo sui confini esterni** (NEXUM, Bedrock, Docling), Rails a livelli all'interno.

---
