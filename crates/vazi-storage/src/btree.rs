//! B+Tree index (Phase 1): insert / search / delete / range scan with
//! node splitting, borrowing and merging. Leaves are linked for scans.
//!
//! Honest scope: this phase keeps the tree in memory (rebuildable from a
//! heap scan). On-disk index pages are a later phase — see
//! docs/FEATURE_STATUS.md. Keys are typically sortable-encoded values
//! (`vazi_types::encode_sortable_key`) mapping to `RecordId`s.

use std::cmp::Ordering;
use vazi_core::{ErrorCode, RecordId, Result, VaziError};
use vazi_types::{encode_sortable_key, Value};

enum Node<K, V> {
    Leaf {
        keys: Vec<K>,
        vals: Vec<V>,
        next: Option<usize>,
    },
    Internal {
        keys: Vec<K>, // separator i = smallest key in children[i+1]
        children: Vec<usize>,
    },
}

pub struct BPlusTree<K: Ord + Clone, V: Clone> {
    nodes: Vec<Option<Node<K, V>>>,
    free: Vec<usize>,
    root: usize,
    order: usize, // max keys per node
    len: usize,
}

impl<K: Ord + Clone, V: Clone> BPlusTree<K, V> {
    pub fn new(order: usize) -> Self {
        assert!(order >= 3, "B+Tree order must be >= 3");
        Self {
            nodes: vec![Some(Node::Leaf {
                keys: Vec::new(),
                vals: Vec::new(),
                next: None,
            })],
            free: Vec::new(),
            root: 0,
            order,
            len: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn min_leaf_keys(&self) -> usize {
        self.order.div_ceil(2)
    }
    fn min_internal_keys(&self) -> usize {
        self.order / 2
    }

    fn alloc(&mut self, node: Node<K, V>) -> usize {
        if let Some(idx) = self.free.pop() {
            self.nodes[idx] = Some(node);
            idx
        } else {
            self.nodes.push(Some(node));
            self.nodes.len() - 1
        }
    }

    fn node(&self, idx: usize) -> &Node<K, V> {
        self.nodes[idx].as_ref().expect("live node")
    }
    fn node_mut(&mut self, idx: usize) -> &mut Node<K, V> {
        self.nodes[idx].as_mut().expect("live node")
    }

    fn first_key(&self, mut idx: usize) -> Option<K> {
        loop {
            match self.node(idx) {
                Node::Leaf { keys, .. } => return keys.first().cloned(),
                Node::Internal { children, .. } => idx = children[0],
            }
        }
    }

    /// Recompute separators of an internal node from its children.
    fn refresh_separators(&mut self, idx: usize) {
        let children = match self.node(idx) {
            Node::Internal { children, .. } => children.clone(),
            Node::Leaf { .. } => return,
        };
        let mut seps = Vec::with_capacity(children.len().saturating_sub(1));
        for child in &children[1..] {
            if let Some(k) = self.first_key(*child) {
                seps.push(k);
            }
        }
        if let Node::Internal { keys, .. } = self.node_mut(idx) {
            *keys = seps;
        }
    }

    fn child_index(keys: &[K], key: &K) -> usize {
        // first separator > key determines the child
        match keys.binary_search(key) {
            Ok(i) => i + 1, // key == separator: belongs to right subtree
            Err(i) => i,
        }
    }

    pub fn search(&self, key: &K) -> Option<&V> {
        let mut idx = self.root;
        loop {
            match self.node(idx) {
                Node::Leaf { keys, vals, .. } => match keys.binary_search(key) {
                    Ok(i) => return Some(&vals[i]),
                    Err(_) => return None,
                },
                Node::Internal { keys, children } => {
                    idx = children[Self::child_index(keys, key)];
                }
            }
        }
    }

    pub fn contains(&self, key: &K) -> bool {
        self.search(key).is_some()
    }

    /// Mutable reference to the value for `key`, if present. Lets
    /// callers update a posting list in place instead of cloning it
    /// out and re-inserting (O(list) copy per write on low-cardinality
    /// index keys). Structure is unchanged: no split/merge can result
    /// from mutating a value.
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let mut idx = self.root;
        loop {
            let is_leaf = matches!(self.node(idx), Node::Leaf { .. });
            if is_leaf {
                return match self.node_mut(idx) {
                    Node::Leaf { keys, vals, .. } => match keys.binary_search(key) {
                        Ok(i) => Some(&mut vals[i]),
                        Err(_) => None,
                    },
                    _ => unreachable!(),
                };
            }
            let child = match self.node(idx) {
                Node::Internal { keys, children } => children[Self::child_index(keys, key)],
                _ => unreachable!(),
            };
            idx = child;
        }
    }

    /// Insert or replace. Returns the previous value if the key existed.
    pub fn insert(&mut self, key: K, val: V) -> Option<V> {
        let (old, split) = self.insert_rec(self.root, key, val);
        if old.is_none() {
            self.len += 1;
        }
        if let Some(new_node) = split {
            let old_root = self.root;
            let root = self.alloc(Node::Internal {
                keys: Vec::new(),
                children: vec![old_root, new_node],
            });
            self.root = root;
            self.refresh_separators(root);
        }
        old
    }

    /// Insert only if absent (unique index enforcement).
    pub fn insert_unique(&mut self, key: K, val: V) -> Result<()> {
        if self.contains(&key) {
            return Err(VaziError::new(
                ErrorCode::DuplicateKey,
                "duplicate key in unique index",
            ));
        }
        self.insert(key, val);
        Ok(())
    }

    fn insert_rec(&mut self, idx: usize, key: K, val: V) -> (Option<V>, Option<usize>) {
        let is_leaf = matches!(self.node(idx), Node::Leaf { .. });
        if is_leaf {
            let (old, needs_split) = match self.node_mut(idx) {
                Node::Leaf { keys, vals, .. } => match keys.binary_search(&key) {
                    Ok(i) => (Some(std::mem::replace(&mut vals[i], val)), false),
                    Err(i) => {
                        keys.insert(i, key);
                        vals.insert(i, val);
                        (None, keys.len() > self.order)
                    }
                },
                _ => unreachable!(),
            };
            if !needs_split {
                return (old, None);
            }
            // Split leaf: right half moves to a new leaf, linked in.
            let (right_keys, right_vals, next) = match self.node_mut(idx) {
                Node::Leaf { keys, vals, next } => {
                    let mid = keys.len().div_ceil(2);
                    let rk = keys.split_off(mid);
                    let rv = vals.split_off(mid);
                    (rk, rv, *next)
                }
                _ => unreachable!(),
            };
            let new_idx = self.alloc(Node::Leaf {
                keys: right_keys,
                vals: right_vals,
                next,
            });
            if let Node::Leaf { next, .. } = self.node_mut(idx) {
                *next = Some(new_idx);
            }
            return (old, Some(new_idx));
        }
        // Internal node
        let child_pos = match self.node(idx) {
            Node::Internal { keys, .. } => Self::child_index(keys, &key),
            _ => unreachable!(),
        };
        let child = match self.node(idx) {
            Node::Internal { children, .. } => children[child_pos],
            _ => unreachable!(),
        };
        let (old, split) = self.insert_rec(child, key, val);
        if let Some(new_child) = split {
            if let Node::Internal { children, .. } = self.node_mut(idx) {
                children.insert(child_pos + 1, new_child);
            }
        }
        self.refresh_separators(idx);
        let needs_split = match self.node(idx) {
            Node::Internal { keys, .. } => keys.len() > self.order,
            _ => false,
        };
        if !needs_split {
            return (old, None);
        }
        let right_children = match self.node_mut(idx) {
            Node::Internal { children, .. } => {
                let mid = children.len().div_ceil(2);
                children.split_off(mid)
            }
            _ => unreachable!(),
        };
        let new_idx = self.alloc(Node::Internal {
            keys: Vec::new(),
            children: right_children,
        });
        self.refresh_separators(idx);
        self.refresh_separators(new_idx);
        (old, Some(new_idx))
    }

    /// Delete a key. Returns the removed value.
    pub fn delete(&mut self, key: &K) -> Option<V> {
        let (old, _) = self.delete_rec(self.root, key);
        if old.is_some() {
            self.len -= 1;
        }
        // Root shrink: internal root with one child.
        loop {
            let shrink = match self.node(self.root) {
                Node::Internal { children, .. } if children.len() == 1 => Some(children[0]),
                _ => None,
            };
            match shrink {
                Some(child) => {
                    let old_root = self.root;
                    self.root = child;
                    self.nodes[old_root] = None;
                    self.free.push(old_root);
                }
                None => break,
            }
        }
        old
    }

    /// Returns (removed value, node underflowed below minimum occupancy).
    fn delete_rec(&mut self, idx: usize, key: &K) -> (Option<V>, bool) {
        let is_leaf = matches!(self.node(idx), Node::Leaf { .. });
        if is_leaf {
            let old = match self.node_mut(idx) {
                Node::Leaf { keys, vals, .. } => match keys.binary_search(key) {
                    Ok(i) => {
                        keys.remove(i);
                        Some(vals.remove(i))
                    }
                    Err(_) => None,
                },
                _ => unreachable!(),
            };
            let underflow = idx != self.root
                && match self.node(idx) {
                    Node::Leaf { keys, .. } => keys.len() < self.min_leaf_keys(),
                    _ => false,
                };
            return (old, underflow);
        }
        let child_pos = match self.node(idx) {
            Node::Internal { keys, .. } => Self::child_index(keys, key),
            _ => unreachable!(),
        };
        let child = match self.node(idx) {
            Node::Internal { children, .. } => children[child_pos],
            _ => unreachable!(),
        };
        let (old, child_underflow) = self.delete_rec(child, key);
        if old.is_none() {
            return (None, false);
        }
        if child_underflow {
            self.fix_underflow(idx, child_pos);
        }
        self.refresh_separators(idx);
        let underflow = idx != self.root
            && match self.node(idx) {
                Node::Internal { keys, .. } => keys.len() < self.min_internal_keys(),
                _ => false,
            };
        (old, underflow)
    }

    fn node_key_count(&self, idx: usize) -> usize {
        match self.node(idx) {
            Node::Leaf { keys, .. } => keys.len(),
            Node::Internal { keys, .. } => keys.len(),
        }
    }

    fn min_keys_for(&self, idx: usize) -> usize {
        match self.node(idx) {
            Node::Leaf { .. } => self.min_leaf_keys(),
            Node::Internal { .. } => self.min_internal_keys(),
        }
    }

    /// Fix children[pos] which dropped below minimum occupancy by borrowing
    /// from a sibling or merging with one.
    fn fix_underflow(&mut self, parent: usize, pos: usize) {
        let children = match self.node(parent) {
            Node::Internal { children, .. } => children.clone(),
            _ => return,
        };
        let child = children[pos];
        // Borrow from left sibling.
        if pos > 0 {
            let left = children[pos - 1];
            if self.node_key_count(left) > self.min_keys_for(left) {
                self.borrow_from_left(left, child);
                self.refresh_separators(parent);
                return;
            }
        }
        // Borrow from right sibling.
        if pos + 1 < children.len() {
            let right = children[pos + 1];
            if self.node_key_count(right) > self.min_keys_for(right) {
                self.borrow_from_right(child, right);
                self.refresh_separators(parent);
                return;
            }
        }
        // Merge: prefer merging child into left sibling.
        if pos > 0 {
            let left = children[pos - 1];
            self.merge_nodes(left, child);
            if let Node::Internal { children, .. } = self.node_mut(parent) {
                children.remove(pos);
            }
            self.nodes[child] = None;
            self.free.push(child);
        } else if children.len() > 1 {
            let right = children[1];
            self.merge_nodes(child, right);
            if let Node::Internal { children, .. } = self.node_mut(parent) {
                children.remove(1);
            }
            self.nodes[right] = None;
            self.free.push(right);
        }
        self.refresh_separators(parent);
    }

    fn borrow_from_left(&mut self, left: usize, child: usize) {
        // Take left's last entry/child and prepend to child.
        enum Moved<K, V> {
            Entry(K, V),
            Child(usize),
        }
        let moved = match self.node_mut(left) {
            Node::Leaf { keys, vals, .. } => Moved::Entry(keys.pop().unwrap(), vals.pop().unwrap()),
            Node::Internal { children, .. } => Moved::Child(children.pop().unwrap()),
        };
        match (moved, self.node_mut(child)) {
            (Moved::Entry(k, v), Node::Leaf { keys, vals, .. }) => {
                keys.insert(0, k);
                vals.insert(0, v);
            }
            (Moved::Child(c), Node::Internal { children, .. }) => {
                children.insert(0, c);
            }
            _ => unreachable!("sibling type mismatch"),
        }
        self.refresh_separators(left);
        self.refresh_separators(child);
    }

    fn borrow_from_right(&mut self, child: usize, right: usize) {
        enum Moved<K, V> {
            Entry(K, V),
            Child(usize),
        }
        let moved = match self.node_mut(right) {
            Node::Leaf { keys, vals, .. } => Moved::Entry(keys.remove(0), vals.remove(0)),
            Node::Internal { children, .. } => Moved::Child(children.remove(0)),
        };
        match (moved, self.node_mut(child)) {
            (Moved::Entry(k, v), Node::Leaf { keys, vals, .. }) => {
                keys.push(k);
                vals.push(v);
            }
            (Moved::Child(c), Node::Internal { children, .. }) => {
                children.push(c);
            }
            _ => unreachable!("sibling type mismatch"),
        }
        self.refresh_separators(child);
        self.refresh_separators(right);
    }

    /// Move all of `right` into `left` (same node kind, left's keys first).
    fn merge_nodes(&mut self, left: usize, right: usize) {
        // Take right node out temporarily.
        let right_node = self.nodes[right].take().expect("live node");
        match (self.node_mut(left), right_node) {
            (
                Node::Leaf { keys, vals, next },
                Node::Leaf {
                    keys: rk,
                    vals: rv,
                    next: rnext,
                },
            ) => {
                keys.extend(rk);
                vals.extend(rv);
                *next = rnext;
            }
            (Node::Internal { children, .. }, Node::Internal { children: rc, .. }) => {
                children.extend(rc);
            }
            _ => unreachable!("sibling type mismatch"),
        }
        // Put a placeholder back; caller frees the slot.
        self.nodes[right] = Some(Node::Leaf {
            keys: Vec::new(),
            vals: Vec::new(),
            next: None,
        });
        self.refresh_separators(left);
    }

    /// All entries with start <= key <= end, in key order, via leaf links.
    pub fn range(&self, start: &K, end: &K) -> Vec<(K, V)> {
        let mut out = Vec::new();
        if start > end {
            return out;
        }
        let mut idx = self.root;
        loop {
            match self.node(idx) {
                Node::Leaf { .. } => break,
                Node::Internal { keys, children } => {
                    idx = children[Self::child_index(keys, start)];
                }
            }
        }
        let mut current = Some(idx);
        while let Some(leaf_idx) = current {
            match self.node(leaf_idx) {
                Node::Leaf { keys, vals, next } => {
                    for (k, v) in keys.iter().zip(vals.iter()) {
                        match k.cmp(end) {
                            Ordering::Greater => return out,
                            _ if k >= start => out.push((k.clone(), v.clone())),
                            _ => {}
                        }
                    }
                    current = *next;
                }
                _ => break,
            }
        }
        out
    }

    pub fn iter_all(&self) -> Vec<(K, V)> {
        let mut idx = self.root;
        loop {
            match self.node(idx) {
                Node::Leaf { .. } => break,
                Node::Internal { children, .. } => idx = children[0],
            }
        }
        let mut out = Vec::with_capacity(self.len);
        let mut current = Some(idx);
        while let Some(leaf_idx) = current {
            match self.node(leaf_idx) {
                Node::Leaf { keys, vals, next } => {
                    out.extend(keys.iter().cloned().zip(vals.iter().cloned()));
                    current = *next;
                }
                _ => break,
            }
        }
        out
    }

    /// Structural self-check used by tests: sorted keys, occupancy bounds,
    /// separator correctness, leaf-chain completeness.
    pub fn validate(&self) -> Result<()> {
        fn check<K: Ord + Clone, V: Clone>(
            tree: &BPlusTree<K, V>,
            idx: usize,
            is_root: bool,
        ) -> Result<usize> {
            match tree.node(idx) {
                Node::Leaf { keys, vals, .. } => {
                    if keys.len() != vals.len() {
                        return Err(VaziError::internal("btree leaf keys/vals mismatch"));
                    }
                    if keys.windows(2).any(|w| w[0] >= w[1]) {
                        return Err(VaziError::internal("btree leaf not sorted"));
                    }
                    if keys.len() > tree.order {
                        return Err(VaziError::internal("btree leaf overfull"));
                    }
                    if !is_root && keys.len() < tree.min_leaf_keys() {
                        return Err(VaziError::internal("btree leaf underfull"));
                    }
                    Ok(keys.len())
                }
                Node::Internal { keys, children } => {
                    if children.len() != keys.len() + 1 {
                        return Err(VaziError::internal("btree internal shape wrong"));
                    }
                    if keys.len() > tree.order {
                        return Err(VaziError::internal("btree internal overfull"));
                    }
                    if !is_root && keys.len() < tree.min_internal_keys() {
                        return Err(VaziError::internal("btree internal underfull"));
                    }
                    for (i, sep) in keys.iter().enumerate() {
                        match tree.first_key(children[i + 1]) {
                            Some(fk) if &fk == sep => {}
                            _ => {
                                return Err(VaziError::internal(
                                    "btree separator != min of right child",
                                ))
                            }
                        }
                    }
                    let mut total = 0;
                    for c in children {
                        total += check(tree, *c, false)?;
                    }
                    Ok(total)
                }
            }
        }
        let counted = check(self, self.root, true)?;
        if counted != self.len {
            return Err(VaziError::internal(format!(
                "btree len {} != counted {counted}",
                self.len
            )));
        }
        let chained = self.iter_all();
        if chained.len() != self.len {
            return Err(VaziError::internal("btree leaf chain incomplete"));
        }
        if chained.windows(2).any(|w| w[0].0 >= w[1].0) {
            return Err(VaziError::internal("btree leaf chain not sorted"));
        }
        Ok(())
    }
}

/// Unique index over typed values, keyed by sortable encoding.
pub struct UniqueIndex {
    tree: BPlusTree<Vec<u8>, RecordId>,
}

impl Default for UniqueIndex {
    fn default() -> Self {
        Self::new()
    }
}

impl UniqueIndex {
    pub fn new() -> Self {
        Self {
            tree: BPlusTree::new(64),
        }
    }
    pub fn insert_unique(&mut self, value: &Value, record_id: RecordId) -> Result<()> {
        self.tree
            .insert_unique(encode_sortable_key(value), record_id)
    }
    pub fn lookup(&self, value: &Value) -> Option<RecordId> {
        self.tree.search(&encode_sortable_key(value)).copied()
    }
    pub fn remove(&mut self, value: &Value) -> Option<RecordId> {
        self.tree.delete(&encode_sortable_key(value))
    }
    pub fn range(&self, start: &Value, end: &Value) -> Vec<(Vec<u8>, RecordId)> {
        self.tree
            .range(&encode_sortable_key(start), &encode_sortable_key(end))
    }
    pub fn len(&self) -> usize {
        self.tree.len()
    }
    pub fn is_empty(&self) -> bool {
        self.tree.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// Deterministic pseudo-random generator (no external crates).
    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            self.0 >> 33
        }
    }

    #[test]
    fn get_mut_updates_posting_list_in_place() {
        let mut t: BPlusTree<i64, Vec<u64>> = BPlusTree::new(4);
        for i in 0..100 {
            t.insert(i, vec![i as u64]);
        }
        // Existing key across split leaves: mutate in place.
        t.get_mut(&50).unwrap().push(999);
        assert_eq!(t.search(&50), Some(&vec![50, 999]));
        t.get_mut(&50).unwrap().retain(|r| *r != 50);
        assert_eq!(t.search(&50), Some(&vec![999]));
        // Absent key: None, tree unchanged.
        assert!(t.get_mut(&1000).is_none());
        assert_eq!(t.len(), 100);
        t.validate().unwrap();
    }

    #[test]
    fn insert_search_delete_range_small_order() {
        let mut t: BPlusTree<i64, i64> = BPlusTree::new(4);
        for i in 0..100 {
            t.insert(i, i * 10);
        }
        t.validate().unwrap();
        assert_eq!(t.len(), 100);
        for i in 0..100 {
            assert_eq!(t.search(&i), Some(&(i * 10)));
        }
        assert_eq!(t.search(&1000), None);
        let r = t.range(&10, &15);
        assert_eq!(
            r.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
            vec![10, 11, 12, 13, 14, 15]
        );
        // Delete every other key, then the rest.
        for i in (0..100).step_by(2) {
            assert_eq!(t.delete(&i), Some(i * 10));
            t.validate().unwrap();
        }
        assert_eq!(t.len(), 50);
        for i in (1..100).step_by(2) {
            assert_eq!(t.delete(&i), Some(i * 10));
        }
        t.validate().unwrap();
        assert!(t.is_empty());
        assert_eq!(t.delete(&42), None);
    }

    #[test]
    fn random_ops_match_btreemap() {
        for order in [3usize, 4, 5, 16, 64] {
            let mut t: BPlusTree<i64, i64> = BPlusTree::new(order);
            let mut reference: BTreeMap<i64, i64> = BTreeMap::new();
            let mut rng = Lcg(0xE70A + order as u64);
            for step in 0..3000 {
                let key = (rng.next() % 500) as i64;
                if rng.next().is_multiple_of(3) {
                    assert_eq!(
                        t.delete(&key),
                        reference.remove(&key),
                        "order {order} step {step}"
                    );
                } else {
                    let val = rng.next() as i64;
                    assert_eq!(t.insert(key, val), reference.insert(key, val));
                }
                if step % 250 == 0 {
                    t.validate().unwrap();
                }
            }
            t.validate().unwrap();
            let mine: Vec<(i64, i64)> = t.iter_all();
            let theirs: Vec<(i64, i64)> = reference.into_iter().collect();
            assert_eq!(mine, theirs, "order {order}");
        }
    }

    #[test]
    fn unique_index_enforces_uniqueness_and_ranges() {
        let mut idx = UniqueIndex::new();
        idx.insert_unique(&Value::Text("a@x.com".into()), RecordId(1))
            .unwrap();
        let err = idx
            .insert_unique(&Value::Text("a@x.com".into()), RecordId(2))
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::DuplicateKey);
        for i in 0..50i64 {
            idx.insert_unique(&Value::Int64(i), RecordId(100 + i as u64))
                .unwrap();
        }
        assert_eq!(idx.lookup(&Value::Int64(7)), Some(RecordId(107)));
        let r = idx.range(&Value::Int64(10), &Value::Int64(12));
        assert_eq!(r.len(), 3);
        assert_eq!(idx.remove(&Value::Int64(7)), Some(RecordId(107)));
        assert_eq!(idx.lookup(&Value::Int64(7)), None);
    }
}
