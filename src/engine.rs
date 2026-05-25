use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use crate::model::{DataValue, LogEntry, MyDbError, Result};

#[derive(serde::Serialize, serde::Deserialize)]
pub struct IndexEntry {
    pub offset: u64,
    pub len: usize,
}

pub struct MyDatabase {
    memtable: BTreeMap<String, DataValue>, // 메모리에 올려진 실제 데이터들
    index: HashMap<String, (String, IndexEntry)>, // key -> (파일명, 인덱스 정보)
    data_dir: String,
    next_seq: u64, // 다음 세그먼트 번호
    wal_file: File,
}

impl MyDatabase {
    pub fn new(dir_path: &str) -> Result<Self> {
        fs::create_dir_all(dir_path).map_err(|e| MyDbError::ConfigError(e.to_string()))?;

        let mut index = HashMap::new();
        let mut max_seq = 0;
        let mut memtable = BTreeMap::new();

        let wal_path = Path::new(dir_path).join("wal.log");
        if wal_path.exists() {
            let mut wal_read = File::open(&wal_path)?;
            loop {
                let mut len_buf = [0u8; 4];
                if wal_read.read_exact(&mut len_buf).is_err() { break; }
                let len = u32::from_le_bytes(len_buf) as usize;

                let mut buf = vec![0u8; len];
                if wal_read.read_exact(&mut buf).is_err() { break; }

                if let Ok(entry) = bincode::deserialize::<LogEntry>(&buf) {
                    memtable.insert(entry.key, entry.value);
                }
            }
            println!("WAL 파일에서 {}개의 항목을 복원했습니다.", memtable.len());
        }

        let wal_file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&wal_path)?;

        let paths = fs::read_dir(dir_path)?;
        let mut entries: Vec<_> = paths
            .filter_map(|r| r.ok())
            .collect();
        // 파일명 순으로 정렬 (시퀀스 번호 순서 보장)
        entries.sort_by_key(|e| e.file_name());

        for entry in entries {
            let path = entry.path();
            if path.extension().map_or(true, |ext| ext != "idx") {
                continue;
            }

            let file_stem = path.file_stem().unwrap().to_str().unwrap().to_string();
            let data_filename = format!("{}.db", file_stem);

            if let Ok(file) = File::open(&path) {
                let temp_idx: HashMap<String, IndexEntry> = serde_json::from_reader(file).unwrap_or_default();
                for (key, idx_entry) in temp_idx {
                    index.insert(key, (data_filename.clone(), idx_entry));
                }
            }

            // 가장 높은 시퀀스 번호 파악 (data_123 -> 123)
            if let Some(seq_str) = file_stem.strip_prefix("data_") {
                if let Ok(seq) = seq_str.parse::<u64>() {
                    max_seq = max_seq.max(seq);
                }
            }
        }

        println!("Loaded {} entries from index files.", index.len());

        Ok(Self { 
            memtable: BTreeMap::new(),
            index,
            data_dir: dir_path.to_string(),
            next_seq: max_seq + 1,
            wal_file,
        })
    }

    // 저장 시: 파일 끝에 쓰고, 위치를 인덱스에 기록
    pub fn set(&mut self, key: String, value: DataValue) -> io::Result<()> {
        // WAL에 쓰기 (Write-Ahead)
        let entry = LogEntry { key: key.clone(), value: value.clone() };
        let serialized = bincode::serialize(&entry).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let len = serialized.len() as u32;
        
        // 데이터의 크기(4바이트) + 실제 바이너리 데이터를 기록
        self.wal_file.write_all(&len.to_le_bytes())?;
        self.wal_file.write_all(&serialized)?;
        self.wal_file.flush()?; // 디스크 동기화

        self.memtable.insert(key, value);

        if self.memtable.len() >= 100 { 
            self.flush_to_disk()?;
        }
        Ok(())
    }

    // 조회 시: 메모리 조회 후 없으면 인덱스로 파일 조회
    pub fn get(&mut self, key: &str) -> Result<DataValue> {
        if let Some(val) = self.memtable.get(key) {
            if *val == DataValue::Deleted {
                return Err(MyDbError::KeyNotFound(key.to_string()));
            }
            return Ok(val.clone());
        }

        let (filename, idx_entry) = self.index.get(key)
            .ok_or_else(|| MyDbError::KeyNotFound(key.to_string()))?;

        let full_path = Path::new(&self.data_dir).join(filename);
        let mut file = File::open(full_path)?;
        file.seek(SeekFrom::Start(idx_entry.offset))?;
        
        let mut buffer = vec![0; idx_entry.len];
        file.read_exact(&mut buffer)?;
        
        let entry: LogEntry = bincode::deserialize(&buffer)?;

        if entry.value == DataValue::Deleted {
            Err(MyDbError::KeyNotFound(key.to_string()))
        } else {
            Ok(entry.value)
        }
    }

    pub fn delete(&mut self, key: String) -> io::Result<()> {
        self.set(key, DataValue::Deleted)
    }

    pub fn compact(&mut self) -> io::Result<()> {
        if self.index.is_empty() { return Ok(()); }
        println!("컴팩션 시작 (백그라운드 또는 수동)");

        // 새로운 세그먼트 시퀀스 번호 할당
        let compact_seq = self.next_seq;
        self.next_seq += 1;

        let tmp_data_path = Path::new(&self.data_dir).join(format!("data_{}.db.tmp", compact_seq));
        let tmp_idx_path = Path::new(&self.data_dir).join(format!("data_{}.idx.tmp", compact_seq));

        let mut tmp_data_file = File::create(&tmp_data_path)?;
        let mut new_idx_map = HashMap::new();
        let mut current_offset = 0;

        // 1. 파일별로 읽어야 할 키들을 그룹화 (I/O 최적화)
        let mut file_to_keys: HashMap<String, Vec<String>> = HashMap::new();
        for (key, (filename, _)) in &self.index {
            file_to_keys.entry(filename.clone()).or_default().push(key.clone());
        }

        // 2. 파일별 순회하며 데이터 추출
        for (filename, keys) in file_to_keys {
            let full_path = Path::new(&self.data_dir).join(&filename);
            let mut file = File::open(full_path)?;

            for key in keys {
                let (_, idx_entry) = &self.index[&key];
                file.seek(SeekFrom::Start(idx_entry.offset))?;
                
                let mut buffer = vec![0; idx_entry.len];
                file.read_exact(&mut buffer)?;
                let entry: LogEntry = bincode::deserialize(&buffer).unwrap();

                // 유효한 데이터만 새 파일에 쓰기
                if entry.value != DataValue::Deleted {
                    let serialized = bincode::serialize(&entry).unwrap();
                    let len = serialized.len();
                    tmp_data_file.write_all(&serialized)?;
                    
                    new_idx_map.insert(key, IndexEntry { offset: current_offset, len });
                    current_offset += len as u64;
                }
            }
        }

        // 임시 인덱스 파일 저장
        let tmp_idx_file = File::create(&tmp_idx_path)?;
        serde_json::to_writer(tmp_idx_file, &new_idx_map)?;

        if new_idx_map.is_empty() {
            println!("유효한 데이터가 없어 세그먼트가 생성되지 않았습니다.");
        }

        // 기존 파일 목록 확보
        let old_files: Vec<String> = self.index.values()
            .map(|(filename, _)| filename.clone())
            .collect::<std::collections::HashSet<_>>() // 중복 제거
            .into_iter()
            .collect();

        // 파일명 변경
        let final_data_path = tmp_data_path.with_extension(""); // .tmp 제거
        let final_idx_path = tmp_idx_path.with_extension(""); 
        fs::rename(&tmp_data_path, &final_data_path)?;
        fs::rename(&tmp_idx_path, &final_idx_path)?;

        // 메모리 인덱스 교체
        let final_data_name = final_data_path.file_name().unwrap().to_str().unwrap().to_string();
        self.index.clear();
        let new_idx_map_len = new_idx_map.len();
        for (k, v) in new_idx_map {
            self.index.insert(k, (final_data_name.clone(), v));
        }

        // 기존 파일 삭제
        let old_files_len = old_files.len();
        for filename in old_files {
            let path = Path::new(&self.data_dir).join(filename);
            let idx_path = path.with_extension("idx");
            let _ = fs::remove_file(path);
            let _ = fs::remove_file(idx_path);
        }

        println!("컴팩션 완료: {}개 파일이 삭제되고, {}개의 키가 새 파일로 이동되었습니다.", old_files_len, new_idx_map_len);
        Ok(())
    }

    // 전수 검사(추후 최적화 필요)
    pub fn filter<F>(&mut self, predicate: F) -> Vec<LogEntry>
    where
        F: Fn(&DataValue) -> bool, // 값(DataValue)을 검사하는 함수를 인자로 받음
    {
        // 모든 키(메모리 + 인덱스)를 수집하여 유니크한 최신 데이터 추출
        let mut all_keys: std::collections::HashSet<String> = self.index.keys().cloned().collect();
        all_keys.extend(self.memtable.keys().cloned());

        all_keys.into_iter()
            .filter_map(|key| {
                self.get(&key).ok().map(|value| LogEntry { key, value })
            })
            .filter(|entry| entry.value != DataValue::Deleted && predicate(&entry.value))
            .collect()
    }

    pub fn get_range(&mut self, start: &str, end: &str) -> Vec<LogEntry> {
        let mut all_keys: std::collections::BTreeSet<String> = self.memtable.keys()
            .filter(|k| k.as_str() >= start && k.as_str() <= end)
            .cloned()
            .collect();

        all_keys.extend(
            self.index.keys()
                .filter(|k| k.as_str() >= start && k.as_str() <= end)
                .cloned()
        );

        let mut results = Vec::new();
        for key in all_keys {
            if let Ok(value) = self.get(&key) {
                if value != DataValue::Deleted {
                    results.push(LogEntry { key, value });
                }
            }
        }
        results
    }

    fn flush_to_disk(&mut self) -> io::Result<()> {
        if self.memtable.is_empty() { return Ok(()); }

        let seq = self.next_seq;
        self.next_seq += 1;

        let file_prefix = format!("data_{}", seq);
        let data_path = Path::new(&self.data_dir).join(format!("{}.db", file_prefix));
        let idx_path = Path::new(&self.data_dir).join(format!("{}.idx", file_prefix));

        let mut data_file = File::create(&data_path)?;
        let mut idx_map = HashMap::new();
        let mut current_offset = 0;

        for (key, value) in &self.memtable {
            let entry = LogEntry { key: key.clone(), value: value.clone() };
            let serialized = bincode::serialize(&entry).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            let len = serialized.len();

            data_file.write_all(&serialized)?;
            idx_map.insert(key.clone(), IndexEntry { offset: current_offset, len });
            current_offset += len as u64;
        }

        let idx_file = File::create(&idx_path)?;
        serde_json::to_writer(idx_file, &idx_map)?;

        for (key, idx_entry) in idx_map {
            self.index.insert(key, (format!("{}.db", file_prefix), idx_entry));
        }

        println!("Successfully flushed {} entries to {}", self.memtable.len(), data_path.display());

        self.wal_file.set_len(0)?;
        self.wal_file.seek(SeekFrom::Start(0))?;
        self.memtable.clear();

        Ok(())
    }
}