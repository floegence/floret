CREATE TABLE floret_thread_header (
  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
  store BLOB NOT NULL CHECK (length(store) = 16),
  file BLOB NOT NULL CHECK (length(file) = 16),
  thread TEXT NOT NULL CHECK (length(thread) > 0),
  format INTEGER NOT NULL CHECK (format = 12),
  leaf_seq INTEGER REFERENCES history_events(seq),
  summary_seq INTEGER REFERENCES history_events(seq),
  summary_text TEXT CHECK(summary_text IS NULL OR length(CAST(summary_text AS BLOB)) BETWEEN 1 AND 640),
  queue_valid INTEGER NOT NULL DEFAULT 1 CHECK(queue_valid IN (0,1)),
  queued_count INTEGER NOT NULL DEFAULT 0 CHECK(queued_count >= 0),
  restored_count INTEGER NOT NULL DEFAULT 0 CHECK(restored_count >= 0),
  pending_count INTEGER NOT NULL DEFAULT 0 CHECK(pending_count >= 0),
  approval_count INTEGER NOT NULL DEFAULT 0 CHECK(approval_count BETWEEN 0 AND pending_count),
  parent_checked_seq INTEGER REFERENCES history_events(seq),
  commit_rev INTEGER NOT NULL DEFAULT 0 CHECK (commit_rev >= 0),
  read_gen INTEGER NOT NULL DEFAULT 1 CHECK (read_gen > 0),
  window_valid INTEGER NOT NULL DEFAULT 1 CHECK(window_valid IN (0,1)),
  context_sources BLOB DEFAULT X'7b7d',
  reading_context BLOB DEFAULT X'7b7d' CHECK(length(reading_context)<=8192),
  model_preceding_seq INTEGER REFERENCES history_events(seq),
  model_current_seq INTEGER REFERENCES history_events(seq),
  work_leaf_seq INTEGER REFERENCES history_events(seq),
  read_leaf_seq INTEGER REFERENCES history_events(seq),
  current_turn TEXT,
  current_status TEXT NOT NULL DEFAULT 'idle' CHECK(current_status IN ('idle','running','waiting','completed','failed','interrupted','cancelled')),
  read_version INTEGER NOT NULL CHECK (read_version > 0),
  read_rev INTEGER NOT NULL DEFAULT 0 CHECK (read_rev BETWEEN 0 AND commit_rev)
) STRICT;
CREATE TABLE floret_thread_preparation (
  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
  fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32)
) STRICT;
CREATE TABLE turn_control_sources (
  turn_id TEXT PRIMARY KEY,
  facts BLOB NOT NULL
) WITHOUT ROWID, STRICT;
CREATE TABLE history_events (
  seq INTEGER PRIMARY KEY,
  event_id TEXT NOT NULL UNIQUE,
  entry_no INTEGER CHECK (entry_no >= 0),
  path_depth INTEGER CHECK (path_depth > 0),
  model_input INTEGER NOT NULL DEFAULT 0 CHECK (model_input IN (0,1)),
  commit_rev INTEGER NOT NULL CHECK (commit_rev > 0),
  kind TEXT NOT NULL, schema_ver INTEGER NOT NULL CHECK (schema_ver > 0),
  at_ns INTEGER, turn_id TEXT, run_id TEXT,
  turn_marker TEXT, content_source TEXT, reasoning_source TEXT,
  call_source TEXT, view_flags INTEGER NOT NULL DEFAULT 0 CHECK (view_flags >= 0),
  recovery_group TEXT CHECK(recovery_group IN ('queue','parent','host_work')),
  parent_no INTEGER REFERENCES history_events(entry_no) CHECK (parent_no < entry_no),
  subject_seq INTEGER REFERENCES history_events(seq),
  object_seq INTEGER REFERENCES history_events(seq),
  scope_key TEXT, request_key TEXT,
  prompt_scope TEXT, prompt_no INTEGER CHECK (prompt_no > 0),
  attempt_id TEXT, ordinal INTEGER CHECK (ordinal >= 0), state TEXT,
  work_head INTEGER NOT NULL DEFAULT 0 CHECK (work_head IN (0,1)),
  model_prev_seq INTEGER REFERENCES history_events(seq) CHECK (model_prev_seq < seq),
  payload BLOB NOT NULL CHECK (length(payload) <= 16384),
  CHECK ((entry_no IS NULL) = (path_depth IS NULL)),
  CHECK ((parent_no IS NOT NULL) = coalesce(path_depth > 1, 0)),
  CHECK (model_input = 0 OR entry_no IS NOT NULL),
  CHECK ((scope_key IS NULL) = (request_key IS NULL)),
  CHECK ((prompt_scope IS NULL) = (prompt_no IS NULL)),
  CHECK (at_ns IS NOT NULL OR prompt_no IS NOT NULL),
  CHECK ((prompt_no IS NOT NULL) = (kind IN ('provider_segment','provider_tools','provider_request','provider_response') AND entry_no IS NULL)),
  CHECK ((attempt_id IS NULL) = (ordinal IS NULL)),
  CHECK ((attempt_id IS NULL) = (state IS NULL)),
  CHECK (state IS NULL OR state IN ('prepared','dispatching','completed','failed','rejected','unknown','cancelled')),
  CHECK (work_head = 0 OR state IS NULL OR state IN ('prepared','dispatching'))
) STRICT;
CREATE INDEX history_commit ON history_events(commit_rev, seq);
CREATE INDEX history_todo ON history_events(seq) WHERE kind='todo_updated';
CREATE UNIQUE INDEX history_continuation ON history_events(kind) WHERE kind='provider_continuation';
CREATE UNIQUE INDEX history_entry_order ON history_events(entry_no);
CREATE INDEX history_branch_edges ON history_events(entry_no) WHERE entry_no IS NOT NULL AND (parent_no IS NULL OR parent_no != entry_no-1);
CREATE TABLE branch_ancestors (
  entry_no INTEGER PRIMARY KEY REFERENCES history_events(entry_no),
  jumps BLOB NOT NULL CHECK(length(jumps) BETWEEN 16 AND 1008 AND length(jumps)%16=0)
) STRICT;
CREATE INDEX history_turn ON history_events(turn_id, seq) WHERE turn_id IS NOT NULL;
CREATE INDEX history_content_source ON history_events(content_source,entry_no) WHERE content_source IS NOT NULL;
CREATE INDEX history_reasoning_source ON history_events(reasoning_source,entry_no) WHERE reasoning_source IS NOT NULL;
CREATE INDEX history_call_source ON history_events(turn_id,call_source,entry_no) WHERE call_source IS NOT NULL;
CREATE INDEX history_window_turn ON history_events(turn_id,entry_no) WHERE (view_flags & 1) != 0;
CREATE INDEX history_started_turn ON history_events(entry_no) WHERE kind='turn_marker' AND turn_marker='started';
CREATE INDEX history_goal_source ON history_events(entry_no) WHERE (view_flags & 2) != 0;
CREATE INDEX history_window_context ON history_events(entry_no) WHERE (view_flags & 4) != 0;
CREATE INDEX history_window_model ON history_events(entry_no) WHERE (view_flags & 8) != 0;
CREATE INDEX history_window_interaction ON history_events(entry_no) WHERE (view_flags & 16) != 0;
CREATE INDEX history_window_response ON history_events(turn_id,run_id,entry_no) WHERE (view_flags & 32) != 0;
CREATE INDEX history_window_summary ON history_events(entry_no) WHERE (view_flags & 64) != 0;
CREATE INDEX history_kind_entry ON history_events(kind,entry_no) WHERE entry_no IS NOT NULL;
CREATE UNIQUE INDEX history_active_turn ON history_events(turn_id) WHERE kind='turn_marker' AND work_head=1;
CREATE INDEX history_recovery_group ON history_events(recovery_group,entry_no) WHERE recovery_group IS NOT NULL;
CREATE INDEX history_subject ON history_events(subject_seq, kind, seq) WHERE subject_seq IS NOT NULL;
CREATE UNIQUE INDEX history_request ON history_events(scope_key, request_key) WHERE request_key IS NOT NULL;
CREATE UNIQUE INDEX history_prompt_order ON history_events(prompt_scope,kind,prompt_no) WHERE prompt_no IS NOT NULL;
CREATE INDEX history_prompt_context ON history_events(prompt_scope,coalesce(json_extract(CAST(payload AS TEXT),'$.lookup.context_entry'),''),prompt_no) WHERE kind='provider_request';
CREATE INDEX history_prompt_request ON history_events(prompt_scope,coalesce(json_extract(CAST(payload AS TEXT),'$.lookup.request'),''),prompt_no) WHERE kind='provider_request';
CREATE INDEX history_prompt_turn ON history_events(prompt_scope,turn_id,prompt_no) WHERE kind='provider_request';
CREATE INDEX history_prompt_surface ON history_events(prompt_scope,coalesce(json_extract(CAST(payload AS TEXT),'$.lookup.surface_turn'),''),prompt_no) WHERE kind='provider_request';
CREATE INDEX history_prompt_toolset ON history_events(prompt_scope,coalesce(json_extract(CAST(payload AS TEXT),'$.lookup.provider'),''),coalesce(json_extract(CAST(payload AS TEXT),'$.lookup.model'),''),prompt_no) WHERE kind='provider_tools';
CREATE INDEX history_prompt_pressure ON history_events(prompt_scope,prompt_no) WHERE kind='provider_response' AND json_extract(CAST(payload AS TEXT),'$.lookup.pressure')=1;
CREATE UNIQUE INDEX history_attempt ON history_events(attempt_id, ordinal) WHERE attempt_id IS NOT NULL;
CREATE UNIQUE INDEX history_open_attempt ON history_events(attempt_id) WHERE work_head = 1 AND attempt_id IS NOT NULL;
CREATE INDEX history_pending ON history_events(kind, seq) WHERE work_head = 1;
CREATE INDEX history_boundary ON history_events(object_seq, commit_rev, seq) WHERE kind = 'output_boundary';
CREATE TABLE queue_sources (
  source_seq INTEGER PRIMARY KEY REFERENCES history_events(seq),
  queue_id TEXT NOT NULL,
  added INTEGER NOT NULL CHECK(added IN (0,1)),
  position INTEGER CHECK(position IS NULL OR (position>=0 AND added=1)),
  restored_from INTEGER REFERENCES queue_sources(source_seq) CHECK(restored_from IS NULL OR (added=0 AND restored_from<source_seq))
) STRICT;
CREATE UNIQUE INDEX queue_pending_id ON queue_sources(queue_id) WHERE position IS NOT NULL;
CREATE INDEX queue_pending_order ON queue_sources(position) WHERE position IS NOT NULL;
CREATE INDEX queue_last_add ON queue_sources(queue_id,source_seq) WHERE added=1;
CREATE INDEX queue_restored ON queue_sources(source_seq) WHERE restored_from IS NOT NULL;
CREATE TABLE goal_sources (
  source_seq INTEGER PRIMARY KEY REFERENCES history_events(seq),
  sources BLOB NOT NULL
) STRICT;
CREATE TABLE control_sources (
  kind TEXT NOT NULL CHECK(kind IN ('steering','interaction','parent_interaction','input_batch','input_ready')),
  turn_id TEXT NOT NULL, run_id TEXT NOT NULL, source_key TEXT NOT NULL CHECK(length(source_key)>0),
  entry_no INTEGER NOT NULL REFERENCES history_events(entry_no),
  PRIMARY KEY(kind,turn_id,run_id,source_key,entry_no)
) STRICT, WITHOUT ROWID;
CREATE TABLE host_work_inbox (
  binding_seq INTEGER PRIMARY KEY REFERENCES history_events(seq),
  settlement_seq INTEGER REFERENCES history_events(seq) CHECK(settlement_seq > binding_seq),
  observed_seq INTEGER REFERENCES history_events(seq) CHECK(observed_seq > binding_seq),
  carried_seq INTEGER REFERENCES history_events(seq) CHECK(carried_seq IS NULL OR (carried_seq > settlement_seq AND settlement_seq IS NOT NULL)),
  blocked INTEGER NOT NULL CHECK(blocked IN (0,1) AND (blocked=1 OR settlement_seq IS NOT NULL)),
  owned INTEGER NOT NULL CHECK(owned IN (0,1)),
  stoppable INTEGER NOT NULL CHECK(stoppable IN (0,1) AND (stoppable=0 OR (owned=1 AND observed_seq IS NULL AND carried_seq IS NULL)))
) STRICT;
CREATE INDEX host_work_pending ON host_work_inbox(binding_seq) WHERE owned=1 AND settlement_seq IS NULL;
CREATE INDEX host_work_stoppable ON host_work_inbox(binding_seq) WHERE stoppable=1;
CREATE INDEX host_work_ready ON host_work_inbox(binding_seq) WHERE settlement_seq IS NOT NULL AND observed_seq IS NULL;
CREATE INDEX host_work_barriers ON host_work_inbox(binding_seq) WHERE blocked=1;
CREATE INDEX host_work_observation ON host_work_inbox(observed_seq) WHERE observed_seq IS NOT NULL;
CREATE INDEX host_work_settled ON host_work_inbox(settlement_seq) WHERE settlement_seq IS NOT NULL;
CREATE TABLE context_lifecycle_sources (
  source_seq INTEGER PRIMARY KEY REFERENCES history_events(seq),
  kind TEXT NOT NULL CHECK(kind IN ('compaction','terminal','observation')),
  turn_id TEXT NOT NULL, run_id TEXT NOT NULL
) STRICT;
CREATE INDEX context_compaction_run ON context_lifecycle_sources(turn_id,run_id) WHERE kind='compaction';
CREATE TABLE content_blocks (
  object_seq INTEGER NOT NULL REFERENCES history_events(seq),
  part INTEGER NOT NULL CHECK (part IN (0,1)),
  block_no INTEGER NOT NULL CHECK (block_no >= 0),
  start_byte INTEGER NOT NULL CHECK (start_byte >= 0),
  bytes BLOB NOT NULL CHECK (length(bytes) BETWEEN 1 AND 65536),
  sha256 BLOB NOT NULL CHECK (length(sha256) = 32),
  PRIMARY KEY (object_seq, part, block_no),
  UNIQUE (object_seq, part, start_byte)
) STRICT, WITHOUT ROWID;
CREATE TABLE read_items (
  generation INTEGER NOT NULL CHECK (generation > 0),
  view_kind TEXT NOT NULL CHECK (view_kind IN ('node','turn','pending','message','tool')),
  node_kind TEXT NOT NULL DEFAULT 'item' CHECK(node_kind IN ('item','process','span','sequence','compaction','receipt','pending')),
  parent_key TEXT NOT NULL DEFAULT '',
  opens_turn INTEGER NOT NULL DEFAULT 0 CHECK(opens_turn IN (0,1) AND (opens_turn=0 OR (view_kind='node' AND node_kind='item' AND role IS 'user' AND turn_id IS NOT NULL))),
  page_parent TEXT GENERATED ALWAYS AS (CASE WHEN opens_turn=1 OR final_depth IS NOT NULL THEN '' WHEN view_kind='node' AND turn_id IS NOT NULL AND node_kind IN ('item','sequence','compaction','receipt') AND (parent_key='' OR substr(parent_key,1,5)='span:') THEN 'process:'||turn_id ELSE parent_key END) VIRTUAL,
  member_count INTEGER NOT NULL DEFAULT 0 CHECK(member_count>=0 AND (node_kind='process' OR member_count=0)),
  nesting INTEGER NOT NULL DEFAULT 0 CHECK(nesting BETWEEN 0 AND 2 OR (nesting=3 AND role IS 'tool' AND turn_id IS NOT NULL AND run_id IS NOT NULL)),
  pending_response INTEGER NOT NULL DEFAULT 0 CHECK(pending_response IN (0,1) AND (pending_response=0 OR (view_kind='node' AND node_kind='item' AND role='assistant'))),
  final_depth INTEGER CHECK(final_depth IS NULL OR (final_depth>0 AND view_kind='node' AND node_kind='item' AND role IS 'assistant')),
  end_position INTEGER CHECK(end_position >= position),
  anchor_item TEXT CHECK(anchor_item IS NULL OR (view_kind='node' AND node_kind='compaction')),
  item_id TEXT NOT NULL, position INTEGER NOT NULL CHECK (position >= 0),
  first_seq INTEGER NOT NULL REFERENCES history_events(seq),
  last_seq INTEGER NOT NULL REFERENCES history_events(seq) CHECK (last_seq >= first_seq),
  source_rev INTEGER NOT NULL CHECK (source_rev > 0),
  turn_id TEXT, run_id TEXT, role TEXT, tool_name TEXT, tool_kind TEXT, status TEXT,
  at_ns INTEGER NOT NULL, completed_ns INTEGER, elapsed_ns INTEGER,
  fold_flags INTEGER NOT NULL CHECK (fold_flags >= 0),
  tool_count INTEGER NOT NULL DEFAULT 0 CHECK(tool_count >= 0),
  failure_count INTEGER NOT NULL DEFAULT 0 CHECK(failure_count BETWEEN 0 AND tool_count),
  summary BLOB NOT NULL CHECK (length(summary) <= 8192),
  reading_text BLOB CHECK(reading_text IS NULL OR (view_kind='node' AND node_kind='item' AND role IN ('assistant','user'))),
  readable_assistant INTEGER NOT NULL DEFAULT 0 CHECK(readable_assistant IN (0,1) AND (readable_assistant=0 OR (role IS 'assistant' AND reading_text IS NOT NULL))),
  inline_bytes INTEGER NOT NULL DEFAULT 0 CHECK(inline_bytes>=0),
  page_cost INTEGER GENERATED ALWAYS AS (512+inline_bytes+length(summary)+length(CAST(item_id AS BLOB))+coalesce(length(CAST(turn_id AS BLOB)),0)+coalesce(length(CAST(run_id AS BLOB)),0)+coalesce(length(CAST(tool_name AS BLOB)),0)) VIRTUAL,
  CHECK((view_kind='pending') = (node_kind='pending')),
  CHECK(view_kind='node' OR (node_kind IN ('item','pending') AND parent_key='')),
  CHECK((node_kind IN ('process','span','sequence')) = (end_position IS NOT NULL)),
  CHECK(node_kind NOT IN ('span','sequence') OR (fold_flags=0 AND turn_id IS NOT NULL AND run_id IS NOT NULL)),
  CHECK(node_kind!='process' OR (parent_key='' AND turn_id IS NOT NULL AND item_id=turn_id AND (member_count>0 OR fold_flags=1))),
  PRIMARY KEY (generation, view_kind, parent_key, first_seq, position, node_kind, item_id),
  UNIQUE (generation, view_kind, node_kind, item_id)
) STRICT, WITHOUT ROWID;
CREATE TABLE read_text_ranges (
  item_id TEXT NOT NULL,
  field TEXT NOT NULL CHECK(field IN ('content','sources')),
  start_byte INTEGER NOT NULL CHECK(start_byte>=0),
  end_byte INTEGER NOT NULL CHECK(end_byte>start_byte),
  packed BLOB,
  body_ref BLOB,
  checksum BLOB NOT NULL CHECK(length(checksum)=32),
  CHECK((packed IS NULL) != (body_ref IS NULL)),
  CHECK(field!='content' OR packed IS NULL OR (length(packed)=end_byte-start_byte AND length(packed)<=8192)),
  PRIMARY KEY(item_id,field,start_byte)
) STRICT, WITHOUT ROWID;
CREATE TABLE read_tool_calls (
  item_id TEXT PRIMARY KEY,
  turn_id TEXT NOT NULL, run_id TEXT NOT NULL, tool_name TEXT NOT NULL, call_id TEXT NOT NULL,
  position INTEGER NOT NULL CHECK(position>0), facets BLOB NOT NULL
) STRICT, WITHOUT ROWID;
CREATE INDEX read_call_lookup ON read_tool_calls(turn_id,call_id,tool_name,run_id,position);
CREATE TABLE read_tool_targets (
  item_id TEXT NOT NULL REFERENCES read_tool_calls(item_id) ON DELETE CASCADE,
  turn_id TEXT NOT NULL, tool_name TEXT NOT NULL, kind TEXT NOT NULL, resource TEXT NOT NULL, position INTEGER NOT NULL,
  PRIMARY KEY(item_id,kind,resource)
) STRICT, WITHOUT ROWID;
CREATE INDEX read_target_latest ON read_tool_targets(turn_id,kind,resource,tool_name,position DESC);
CREATE UNIQUE INDEX read_item_position ON read_items(generation, view_kind, position) WHERE node_kind='item';
CREATE INDEX read_visible_position ON read_items(generation,position) WHERE view_kind='node' AND node_kind='item' AND fold_flags=0;
CREATE INDEX read_event_boundary ON read_items(generation,first_seq) WHERE view_kind='node' AND node_kind IN ('compaction','receipt');
CREATE INDEX read_receipts ON read_items(generation,first_seq) WHERE view_kind='node' AND node_kind='receipt';
CREATE INDEX read_visible_siblings ON read_items(generation,page_parent,first_seq,position,node_kind,item_id,page_cost) WHERE view_kind='node' AND fold_flags=0;
CREATE INDEX read_without_receipts ON read_items(generation,page_parent,first_seq,position,node_kind,item_id,page_cost) WHERE view_kind='node' AND node_kind!='receipt' AND fold_flags=0;
CREATE INDEX read_open_compaction ON read_items(generation,turn_id,run_id) WHERE view_kind='node' AND node_kind='compaction' AND status='running';
CREATE INDEX read_current_compaction ON read_items(generation,last_seq,item_id) WHERE view_kind='node' AND node_kind='compaction' AND status='running';
CREATE INDEX read_pending_response ON read_items(generation,turn_id,run_id,position) WHERE pending_response=1;
CREATE INDEX read_run_text ON read_items(generation,turn_id,run_id,position DESC,item_id) WHERE readable_assistant=1 AND fold_flags=0;
CREATE INDEX read_run_final ON read_items(generation,turn_id,run_id) WHERE readable_assistant=1 AND fold_flags=0 AND final_depth IS NOT NULL;
CREATE UNIQUE INDEX read_opening_prompt ON read_items(generation,turn_id) WHERE opens_turn=1;
CREATE INDEX read_latest_input ON read_items(generation,first_seq DESC) WHERE view_kind='pending' AND role='input';
CREATE INDEX read_time ON read_items(generation, view_kind, at_ns, item_id);
CREATE INDEX read_turn ON read_items(generation, view_kind, turn_id, position);
CREATE INDEX read_unfolded ON read_items(generation, view_kind, position) WHERE fold_flags = 0 AND node_kind='item';
CREATE INDEX read_reserved ON read_items(generation, view_kind, position) WHERE fold_flags = 1;
CREATE INDEX read_tool_name ON read_items(generation, tool_name, item_id) WHERE view_kind = 'tool';
CREATE INDEX read_completed ON read_items(generation, completed_ns, item_id) WHERE view_kind = 'tool';
CREATE INDEX read_elapsed ON read_items(generation, elapsed_ns, item_id) WHERE view_kind = 'tool';
