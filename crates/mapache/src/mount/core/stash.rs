#[cfg(any(unix, test))]
use std::time::Duration;
use std::{collections::BTreeMap, path::PathBuf, time::SystemTime};

use crate::{
    common::ID,
    fs::node::{Node, NodeType},
};

pub(crate) const BLKSIZE: u32 = 512;
#[cfg(unix)]
pub(crate) const TTL: Duration = Duration::from_secs(60);

/// Inode number used by both mount adapters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct Ino(pub u64);

impl Ino {
    pub(crate) const ROOT: Self = Self(1);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileKind {
    RegularFile,
    Directory,
    Symlink,
    BlockDevice,
    CharDevice,
    NamedPipe,
    Socket,
}

/// Platform-neutral file attributes. Each adapter converts this into its
/// native attribute type (`fuser::FileAttr` or WinFsp `FileInfo`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileAttr {
    pub ino: Ino,
    pub size: u64,
    pub blocks: u64,
    pub atime: SystemTime,
    pub mtime: SystemTime,
    pub ctime: SystemTime,
    pub crtime: SystemTime,
    pub kind: FileKind,
    pub perm: u16,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
    pub rdev: u32,
    pub blksize: u32,
}

#[derive(Debug, Clone)]
pub(crate) struct FsNode {
    #[allow(dead_code)]
    pub inode: Ino,
    pub parent: Ino,
    pub name: String,
    pub attr: FileAttr,
    pub kind: NodeKind,
}

#[derive(Debug, Clone)]
pub(crate) enum NodeKind {
    /// A directory we have fully loaded into memory
    Dir { children: BTreeMap<String, Ino> },
    /// A directory represented by a Tree ID that we haven't loaded yet
    LazyDir { tree_id: ID },
    /// A standard file with content blobs
    File { blobs: Vec<ID> },
    /// A symlink
    Symlink { target: String },
}

/// A purely synchronous structure that manages the inode mapping and
/// in-memory tree of virtual filesystem nodes.
pub(crate) struct Stash {
    ino_counter: u64,
    nodes: BTreeMap<Ino, FsNode>,
    snapshot_roots: BTreeMap<Ino, PathBuf>,
    created_time: SystemTime,
}

impl Stash {
    pub(crate) fn new(created_time: SystemTime) -> Self {
        let root_attr = simple_attr(Ino::ROOT, FileKind::Directory, 0, created_time);

        let mut nodes = BTreeMap::new();
        nodes.insert(
            Ino::ROOT,
            FsNode {
                inode: Ino::ROOT,
                parent: Ino::ROOT,
                name: String::new(),
                attr: root_attr,
                kind: NodeKind::Dir {
                    children: BTreeMap::new(),
                },
            },
        );

        let mut snapshot_roots = BTreeMap::new();
        snapshot_roots.insert(Ino::ROOT, PathBuf::from("/"));

        Self {
            ino_counter: Ino::ROOT.0,
            nodes,
            snapshot_roots,
            created_time,
        }
    }

    pub(crate) fn add_dir(&mut self, parent: Ino, name: String) -> Ino {
        let attr = self.create_attr(FileKind::Directory, 0);
        self.insert_entry(
            parent,
            name,
            attr,
            NodeKind::Dir {
                children: BTreeMap::new(),
            },
        )
    }

    pub(crate) fn add_snapshot_dir(
        &mut self,
        parent: Ino,
        name: String,
        tree_id: ID,
        source_root: PathBuf,
    ) -> Ino {
        let attr = self.create_attr(FileKind::Directory, 0);
        let ino = self.insert_entry(parent, name, attr, NodeKind::LazyDir { tree_id });
        let source_root = if source_root.as_os_str().is_empty() {
            PathBuf::from("/")
        } else {
            source_root
        };
        self.snapshot_roots.insert(ino, source_root);
        ino
    }

    pub(crate) fn add_symlink(&mut self, parent: Ino, name: String, target: String) -> Ino {
        let attr = self.create_attr(FileKind::Symlink, target.len() as u64);
        self.insert_entry(parent, name, attr, NodeKind::Symlink { target })
    }

    pub(crate) fn get_attr_by_name(&self, parent: Ino, name: &str) -> Option<FileAttr> {
        if name == "." {
            return self.get_attr(parent);
        }
        if name == ".." {
            let parent_node = self.nodes.get(&parent)?;
            return self.get_attr(parent_node.parent);
        }
        let parent_node = self.nodes.get(&parent)?;
        let NodeKind::Dir { children } = &parent_node.kind else {
            return None;
        };
        let ino = children.get(name).copied()?;
        self.get_attr(ino)
    }

    pub(crate) fn get_attr(&self, ino: Ino) -> Option<FileAttr> {
        self.nodes.get(&ino).map(|n| n.attr)
    }

    pub(crate) fn get_node(&self, ino: Ino) -> Option<&FsNode> {
        self.nodes.get(&ino)
    }

    /// Resolves a Windows-style NT path (e.g. `\snapshots\ids\latest`)
    /// against the stash. Components may be separated by `\` or `/`.
    #[cfg(test)]
    pub(crate) fn lookup_by_path(&self, path: &str) -> Option<Ino> {
        let mut ino = Ino::ROOT;
        for component in path.split(['\\', '/']).filter(|s| !s.is_empty()) {
            let node = self.nodes.get(&ino)?;
            let NodeKind::Dir { children } = &node.kind else {
                return None;
            };
            ino = *children.get(component)?;
        }
        Some(ino)
    }

    #[cfg(any(unix, test))]
    pub(crate) fn read_dir(
        &self,
        ino: Ino,
        offset: u64,
        mut visit: impl FnMut(FileAttr, &str, u64) -> bool,
    ) {
        let node = match self.nodes.get(&ino) {
            Some(n) => n,
            None => return,
        };

        if offset == 0 && visit(node.attr, ".", 1) {
            return;
        }
        if offset <= 1
            && let Some(parent) = self.nodes.get(&node.parent)
            && visit(parent.attr, "..", 2)
        {
            return;
        }

        let after = if offset > 2 {
            let Some(previous) = offset
                .checked_sub(2)
                .map(Ino)
                .and_then(|i| self.nodes.get(&i))
            else {
                return;
            };
            if previous.parent != ino {
                return;
            }
            Some(previous.name.as_str())
        } else {
            None
        };

        self.visit_children_after(ino, after, |attr, name| {
            visit(attr, name, attr.ino.0.saturating_add(2))
        });
    }

    /// Visits children strictly after `marker`, in name order.
    #[cfg(any(unix, windows, test))]
    pub(crate) fn visit_children_after(
        &self,
        ino: Ino,
        marker: Option<&str>,
        mut visit: impl FnMut(FileAttr, &str) -> bool,
    ) {
        let Some(node) = self.nodes.get(&ino) else {
            return;
        };
        let NodeKind::Dir { children } = &node.kind else {
            return;
        };
        use std::ops::Bound::{Excluded, Unbounded};
        for (name, &child_ino) in
            children.range::<str, _>((marker.map_or(Unbounded, Excluded), Unbounded))
        {
            if let Some(child) = self.nodes.get(&child_ino)
                && visit(child.attr, name)
            {
                return;
            }
        }
    }

    pub(crate) fn read_link(&self, ino: Ino) -> Option<String> {
        match self.nodes.get(&ino)? {
            FsNode {
                kind: NodeKind::Symlink { target },
                ..
            } => Some(target.clone()),
            _ => None,
        }
    }

    #[cfg(any(unix, windows, test))]
    pub(crate) fn snapshot_root_info(&self, ino: Ino) -> Option<(Ino, PathBuf)> {
        let mut current = ino;
        loop {
            if let Some(source_root) = self.snapshot_roots.get(&current) {
                return Some((current, source_root.clone()));
            }
            let node = self.nodes.get(&current)?;
            if node.parent == current {
                return None;
            }
            current = node.parent;
        }
    }

    #[cfg(any(unix, windows, test))]
    pub(crate) fn path_components_from(&self, root: Ino, ino: Ino) -> Option<Vec<String>> {
        let mut components = Vec::new();
        let mut current = ino;
        while current != root {
            let node = self.nodes.get(&current)?;
            let parent_ino = node.parent;
            let parent = self.nodes.get(&parent_ino)?;
            if !matches!(parent.kind, NodeKind::Dir { .. }) {
                return None;
            }
            components.push(node.name.clone());
            current = parent_ino;
        }
        components.reverse();
        Some(components)
    }

    pub(crate) fn upgrade_lazy_dir(
        &mut self,
        ino: Ino,
        children_nodes: Vec<(String, NodeKind, FileAttr)>,
    ) {
        let mut children_map = BTreeMap::new();

        for (name, kind, attr) in children_nodes {
            let child_ino = attr.ino;
            self.nodes.insert(
                child_ino,
                FsNode {
                    inode: child_ino,
                    parent: ino,
                    name: name.clone(),
                    attr,
                    kind,
                },
            );

            children_map.insert(name, child_ino);
        }

        if let Some(node) = self.nodes.get_mut(&ino) {
            let child_count = children_map.len();
            node.kind = NodeKind::Dir {
                children: children_map,
            };

            if node.attr.kind == FileKind::Directory {
                node.attr.nlink = 2 + child_count as u32;
            }
        }
    }

    pub(crate) fn upgrade_root_to_lazy_dir(&mut self, tree_id: ID, source_root: PathBuf) {
        let source_root = if source_root.as_os_str().is_empty() {
            PathBuf::from("/")
        } else {
            source_root
        };
        self.snapshot_roots.insert(Ino::ROOT, source_root);
        if let Some(node) = self.nodes.get_mut(&Ino::ROOT) {
            node.kind = NodeKind::LazyDir { tree_id };
        }
    }

    fn insert_entry(
        &mut self,
        parent_ino: Ino,
        name: String,
        attr: FileAttr,
        kind: NodeKind,
    ) -> Ino {
        let ino = attr.ino;

        self.nodes.insert(
            ino,
            FsNode {
                inode: ino,
                parent: parent_ino,
                name: name.clone(),
                attr,
                kind,
            },
        );

        // Update parent's children list
        if let Some(parent) = self.nodes.get_mut(&parent_ino)
            && let NodeKind::Dir { children } = &mut parent.kind
        {
            children.insert(name, ino);
        }

        ino
    }

    fn create_attr(&mut self, kind: FileKind, size: u64) -> FileAttr {
        self.ino_counter += 1;
        simple_attr(Ino(self.ino_counter), kind, size, self.created_time)
    }

    pub(crate) fn next_ino(&mut self) -> Ino {
        self.ino_counter += 1;
        Ino(self.ino_counter)
    }
}

pub(crate) fn simple_attr(ino: Ino, kind: FileKind, size: u64, time: SystemTime) -> FileAttr {
    FileAttr {
        ino,
        size,
        blocks: size.div_ceil(BLKSIZE as u64),
        atime: time,
        mtime: time,
        ctime: time,
        crtime: time,
        kind,
        perm: 0o755,
        nlink: if kind == FileKind::Directory { 2 } else { 1 },
        uid: 0,
        gid: 0,
        rdev: 0,
        blksize: BLKSIZE,
    }
}

pub(crate) fn node_to_fileattr(ino: Ino, parent_time: SystemTime, node: &Node) -> FileAttr {
    let kind = match node.node_type {
        NodeType::File => FileKind::RegularFile,
        NodeType::Directory => FileKind::Directory,
        NodeType::Symlink => FileKind::Symlink,
        NodeType::BlockDevice => FileKind::BlockDevice,
        NodeType::CharDevice => FileKind::CharDevice,
        NodeType::Fifo => FileKind::NamedPipe,
        NodeType::Socket => FileKind::Socket,
    };

    let size = node.metadata.size;

    FileAttr {
        ino,
        size,
        blocks: size.div_ceil(BLKSIZE as u64),
        atime: node.metadata.accessed_time.unwrap_or(parent_time),
        mtime: node.metadata.modified_time.unwrap_or(parent_time),
        ctime: node.metadata.created_time.unwrap_or(parent_time),
        crtime: node.metadata.created_time.unwrap_or(parent_time),
        kind,
        perm: (node.metadata.mode.unwrap_or(0o755) & 0o7777) as u16,
        nlink: if kind == FileKind::Directory { 2 } else { 1 },
        uid: node.metadata.owner_uid.unwrap_or(0),
        gid: node.metadata.owner_gid.unwrap_or(0),
        rdev: node.metadata.rdev.unwrap_or(0) as u32,
        blksize: BLKSIZE,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attr(ino: Ino, kind: FileKind) -> FileAttr {
        simple_attr(ino, kind, 0, SystemTime::UNIX_EPOCH)
    }

    #[test]
    fn stash_tracks_paths_dot_entries_and_symlinks() {
        let mut stash = Stash::new(SystemTime::UNIX_EPOCH);
        let dir = stash.add_dir(Ino::ROOT, "dir".to_string());
        let lazy = stash.add_snapshot_dir(
            dir,
            "snap".to_string(),
            ID::from_content(b"tree"),
            PathBuf::from("/"),
        );
        let link = stash.add_symlink(Ino::ROOT, "link".to_string(), "target".to_string());

        assert_ne!(dir, Ino::ROOT);
        assert_ne!(lazy, dir);
        assert_ne!(link, lazy);

        assert_eq!(
            stash.get_attr_by_name(Ino::ROOT, "."),
            stash.get_attr(Ino::ROOT)
        );
        assert_eq!(stash.get_attr_by_name(dir, ".."), stash.get_attr(Ino::ROOT));
        assert_eq!(
            stash.get_attr_by_name(Ino::ROOT, "dir").map(|a| a.kind),
            Some(FileKind::Directory)
        );
        assert_eq!(stash.get_attr_by_name(Ino::ROOT, "missing"), None);
        assert_eq!(
            stash.get_attr_by_name(dir, "snap").map(|a| a.ino),
            Some(lazy)
        );
        assert_eq!(stash.read_link(link).as_deref(), Some("target"));
        assert_eq!(stash.read_link(dir), None);

        let mut names = Vec::new();
        stash.read_dir(Ino::ROOT, 0, |_, name, _| {
            names.push(name.to_string());
            false
        });
        assert_eq!(names, [".", "..", "dir", "link"]);

        let mut names = Vec::new();
        stash.read_dir(Ino::ROOT, 2, |_, name, _| {
            names.push(name.to_string());
            false
        });
        assert_eq!(names, ["dir", "link"]);

        let mut names = Vec::new();
        stash.read_dir(Ino::ROOT, 1, |_, name, _| {
            names.push(name.to_string());
            name == ".."
        });
        assert_eq!(names, [".."]);

        let mut names = Vec::new();
        stash.read_dir(Ino::ROOT, dir.0 + 2, |_, name, _| {
            names.push(name.to_string());
            false
        });
        assert_eq!(names, ["link"]);

        match &stash.get_node(lazy).unwrap().kind {
            NodeKind::LazyDir { .. } => {}
            other => panic!("expected a lazy directory, got {other:?}"),
        }
    }

    #[test]
    fn stash_upgrade_lazy_dir_indexes_children() {
        let mut stash = Stash::new(SystemTime::UNIX_EPOCH);
        let lazy = stash.add_snapshot_dir(
            Ino::ROOT,
            "snap".to_string(),
            ID::from_content(b"tree"),
            PathBuf::from("/"),
        );
        let ino_a = stash.next_ino();
        let ino_b = stash.next_ino();
        let blob_id = ID::from_content(b"blob");

        let mut attr_a = attr(ino_a, FileKind::RegularFile);
        attr_a.size = 7;
        let attr_b = attr(ino_b, FileKind::Symlink);

        stash.upgrade_lazy_dir(
            lazy,
            vec![
                (
                    "a".to_string(),
                    NodeKind::File {
                        blobs: vec![blob_id],
                    },
                    attr_a,
                ),
                (
                    "b".to_string(),
                    NodeKind::Symlink {
                        target: "a".to_string(),
                    },
                    attr_b,
                ),
            ],
        );

        assert_eq!(stash.get_attr_by_name(lazy, "a").map(|a| a.size), Some(7));
        assert_eq!(
            stash.get_attr_by_name(lazy, "b").map(|a| a.kind),
            Some(FileKind::Symlink)
        );
        assert_eq!(stash.get_node(lazy).unwrap().attr.nlink, 4);

        let mut names = Vec::new();
        stash.read_dir(lazy, 0, |_, name, _| {
            names.push(name.to_string());
            false
        });
        assert_eq!(names, [".", "..", "a", "b"]);

        assert_eq!(stash.get_node(ino_a).unwrap().parent, lazy);
        assert_eq!(stash.read_link(ino_b).as_deref(), Some("a"));
        match &stash.get_node(ino_a).unwrap().kind {
            NodeKind::File { blobs } => assert_eq!(blobs, &[blob_id]),
            other => panic!("expected a file, got {other:?}"),
        }
    }

    #[test]
    fn stash_lookup_by_path() {
        let mut stash = Stash::new(SystemTime::UNIX_EPOCH);
        let snapshots = stash.add_dir(Ino::ROOT, "snapshots".to_string());
        let ids = stash.add_dir(snapshots, "ids".to_string());
        let latest = stash.add_symlink(ids, "latest".to_string(), "abcd".to_string());

        assert_eq!(stash.lookup_by_path("\\"), Some(Ino::ROOT));
        assert_eq!(stash.lookup_by_path("\\snapshots"), Some(snapshots));
        assert_eq!(
            stash.lookup_by_path("\\snapshots\\ids\\latest"),
            Some(latest)
        );
        assert_eq!(stash.lookup_by_path("/snapshots/ids/latest/"), Some(latest));
        assert_eq!(stash.lookup_by_path("\\snapshots\\missing"), None);
        assert_eq!(
            stash.lookup_by_path("\\snapshots\\ids\\latest\\child"),
            None
        );
        assert_eq!(
            stash.path_components_from(Ino::ROOT, latest),
            Some(vec![
                "snapshots".to_string(),
                "ids".to_string(),
                "latest".to_string()
            ])
        );
        let mut names = Vec::new();
        stash.visit_children_after(ids, None, |_, name| {
            names.push(name.to_string());
            false
        });
        assert_eq!(names, ["latest"]);
    }

    #[test]
    fn node_to_fileattr_maps_metadata() {
        let parent_time = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
        let modified = SystemTime::UNIX_EPOCH + Duration::from_secs(200);

        let mut node = Node {
            name: "n".to_string(),
            metadata: crate::fs::node::Metadata {
                size: 123,
                mode: Some(0o104_755),
                owner_uid: Some(1000),
                owner_gid: Some(1001),
                rdev: Some(42),
                modified_time: Some(modified),
                ..Default::default()
            },
            ..Default::default()
        };

        for (node_type, expected_kind) in [
            (NodeType::File, FileKind::RegularFile),
            (NodeType::Directory, FileKind::Directory),
            (NodeType::Symlink, FileKind::Symlink),
            (NodeType::BlockDevice, FileKind::BlockDevice),
            (NodeType::CharDevice, FileKind::CharDevice),
            (NodeType::Fifo, FileKind::NamedPipe),
            (NodeType::Socket, FileKind::Socket),
        ] {
            node.node_type = node_type;
            let actual = node_to_fileattr(Ino(9), parent_time, &node);
            assert_eq!(actual.kind, expected_kind);
            assert_eq!(actual.perm, 0o4755, "file-type bits must be masked out");
            assert_eq!(actual.uid, 1000);
            assert_eq!(actual.gid, 1001);
            assert_eq!(actual.rdev, 42);
            assert_eq!(actual.size, 123);
            assert_eq!(actual.blocks, 123u64.div_ceil(BLKSIZE as u64));
            assert_eq!(actual.mtime, modified);
            assert_eq!(
                actual.atime, parent_time,
                "missing atime falls back to parent"
            );
        }
    }
}
