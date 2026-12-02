/*
 * Copyright 2022 CloudWeGo Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * The MIT License (MIT)
 *
 * Copyright (c) 2021 LabStack
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 *
 * This file may have been modified by CloudWeGo authors. All CloudWeGo
 * Modifications are Copyright 2022 CloudWeGo Authors.
 */

package route

import (
	"bytes"
	"fmt"
	"net/url"
	"strings"
	"unicode"

	"github.com/cloudwego/hertz/internal/bytesconv"
	"github.com/cloudwego/hertz/internal/bytestr"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/route/param"
)

type router struct {
	method string
	root   *node
}

type MethodTrees []*router

func (trees MethodTrees) get(method string) *router {
	for _, tree := range trees {
		if tree.method == method {
			return tree
		}
	}
	return nil
}

func countParams(path string) uint16 {
	var n uint16
	s := bytesconv.S2b(path)
	n += uint16(bytes.Count(s, bytestr.StrColon))
	n += uint16(bytes.Count(s, bytestr.StrStar))
	return n
}

// clone returns a deep copy of the method tree. Registrations are applied to
// the clone first and only swapped in once they fully succeed, so a failed
// registration can never leave partial nodes in the live table and in-flight
// requests keep traversing the immutable tree they started with.
func (r *router) clone() *router {
	if r == nil {
		return nil
	}
	return &router{
		method: r.method,
		root:   r.root.clone(nil),
	}
}

func (n *node) clone(parent *node) *node {
	if n == nil {
		return nil
	}
	cp := &node{
		kind:     n.kind,
		label:    n.label,
		prefix:   n.prefix,
		parent:   parent,
		ppath:    n.ppath,
		pnames:   append([]string(nil), n.pnames...),
		handlers: n.handlers,
		isLeaf:   n.isLeaf,
	}
	if n.children != nil {
		cp.children = make(children, len(n.children))
		for i, child := range n.children {
			cp.children[i] = child.clone(cp)
		}
	}
	cp.paramChild = n.paramChild.clone(cp)
	cp.anyChild = n.anyChild.clone(cp)
	return cp
}

type (
	node struct {
		kind     kind
		label    byte
		prefix   string
		parent   *node
		children children
		// original path
		ppath string
		// param names
		pnames     []string
		handlers   app.HandlersChain
		paramChild *node
		anyChild   *node
		// isLeaf indicates that node does not have child routes
		isLeaf bool
	}
	kind     uint8
	children []*node
)

const (
	// static kind
	skind kind = iota
	// param kind
	pkind
	// all kind
	akind
	paramLabel = byte(':')
	anyLabel   = byte('*')
	slash      = "/"
	nilString  = ""
)

func checkPathValid(path string) {
	if path == nilString {
		panic("empty path")
	}
	if path[0] != '/' {
		panic("path must begin with '/'")
	}
	for i, c := range []byte(path) {
		switch c {
		case ':':
			if (i < len(path)-1 && path[i+1] == '/') || i == (len(path)-1) {
				panic("wildcards must be named with a non-empty name in path '" + path + "'")
			}
			i++
			for ; i < len(path) && path[i] != '/'; i++ {
				if path[i] == ':' || path[i] == '*' {
					panic("only one wildcard per path segment is allowed, find multi in path '" + path + "'")
				}
			}
		case '*':
			if i == len(path)-1 {
				panic("wildcards must be named with a non-empty name in path '" + path + "'")
			}
			if i > 0 && path[i-1] != '/' {
				panic(" no / before wildcards in path " + path)
			}
			for ; i < len(path); i++ {
				if path[i] == '/' {
					panic("catch-all routes are only allowed at the end of the path in path '" + path + "'")
				}
			}
		}
	}
}

// addRoute adds a node with the given handle to the path.
//
// It returns a non-nil error instead of mutating the tree when the new route
// conflicts with an already registered one, so callers can validate before the
// live routing table is touched. Malformed paths still panic: they are
// programming errors rather than runtime conflicts.
func (r *router) addRoute(path string, h app.HandlersChain) error {
	checkPathValid(path)

	var (
		pnames []string // Param names
		ppath  = path   // Pristine path
	)

	if h == nil {
		panic(fmt.Sprintf("Adding route without handler function: %v", path))
	}

	// Add the front static route part of a non-static route
	for i, lcpIndex := 0, len(path); i < lcpIndex; i++ {
		// param route
		if path[i] == paramLabel {
			j := i + 1

			if err := r.insert(path[:i], nil, skind, nilString, nil, ppath, nilString); err != nil {
				return err
			}
			for ; i < lcpIndex && path[i] != '/'; i++ {
			}

			pnames = append(pnames, path[j:i])
			path = path[:j] + path[i:]
			i, lcpIndex = j, len(path)

			if i == lcpIndex {
				// path node is last fragment of route path. ie. `/users/:id`
				return r.insert(path[:i], h, pkind, ppath, pnames, ppath, nilString)
			} else {
				// suffix is the static remainder the new route reaches after
				// this wildcard node, used to tell a sibling fork from a shared
				// wildcard position when the node already ends another route.
				suffix := ppath[i:]
				if err := r.insert(path[:i], nil, pkind, nilString, pnames, ppath, suffix); err != nil {
					return err
				}
			}
		} else if path[i] == anyLabel {
			if err := r.insert(path[:i], nil, skind, nilString, nil, ppath, nilString); err != nil {
				return err
			}
			pnames = append(pnames, path[i+1:])
			return r.insert(path[:i+1], h, akind, ppath, pnames, ppath, nilString)
		}
	}

	return r.insert(path, h, skind, ppath, pnames, ppath, nilString)
}

// insert walks the tree and creates the missing nodes for a single fragment of
// a registration. fullPath is the pristine route path and is only used to
// build conflict errors; ppath is stored on a node when it carries handlers.
// suffix is non-empty only for an intermediate wildcard insert (h == nil): it
// is the path remainder reached after the wildcard, used to distinguish a
// sibling fork (brand-new branch) from a shared wildcard position whose name
// must stay consistent.
func (r *router) insert(path string, h app.HandlersChain, t kind, ppath string, pnames []string, fullPath, suffix string) error {
	currentNode := r.root
	if currentNode == nil {
		panic("hertz: invalid node")
	}
	search := path

	for {
		searchLen := len(search)
		prefixLen := len(currentNode.prefix)
		lcpLen := 0

		max := prefixLen
		if searchLen < max {
			max = searchLen
		}
		for ; lcpLen < max && search[lcpLen] == currentNode.prefix[lcpLen]; lcpLen++ {
		}

		if lcpLen == 0 {
			// At root node
			currentNode.label = search[0]
			currentNode.prefix = search
			if h != nil {
				currentNode.kind = t
				currentNode.handlers = h
				currentNode.ppath = ppath
				currentNode.pnames = pnames
			}
			currentNode.isLeaf = currentNode.children == nil && currentNode.paramChild == nil && currentNode.anyChild == nil
		} else if lcpLen < prefixLen {
			// Split node
			n := newNode(
				currentNode.kind,
				currentNode.prefix[lcpLen:],
				currentNode,
				currentNode.children,
				currentNode.handlers,
				currentNode.ppath,
				currentNode.pnames,
				currentNode.paramChild,
				currentNode.anyChild,
			)
			// Update parent path for all children to new node
			for _, child := range currentNode.children {
				child.parent = n
			}
			if currentNode.paramChild != nil {
				currentNode.paramChild.parent = n
			}
			if currentNode.anyChild != nil {
				currentNode.anyChild.parent = n
			}

			// Reset parent node
			currentNode.kind = skind
			currentNode.label = currentNode.prefix[0]
			currentNode.prefix = currentNode.prefix[:lcpLen]
			currentNode.children = nil
			currentNode.handlers = nil
			currentNode.ppath = nilString
			currentNode.pnames = nil
			currentNode.paramChild = nil
			currentNode.anyChild = nil
			currentNode.isLeaf = false

			// Only Static children could reach here
			currentNode.children = append(currentNode.children, n)

			if lcpLen == searchLen {
				// At parent node
				currentNode.kind = t
				currentNode.handlers = h
				currentNode.ppath = ppath
				currentNode.pnames = pnames
			} else {
				// Create child node
				n = newNode(t, search[lcpLen:], currentNode, nil, h, ppath, pnames, nil, nil)
				// Only Static children could reach here
				currentNode.children = append(currentNode.children, n)
			}
			currentNode.isLeaf = currentNode.children == nil && currentNode.paramChild == nil && currentNode.anyChild == nil
		} else if lcpLen < searchLen {
			search = search[lcpLen:]
			c := currentNode.findChildWithLabel(search[0])
			if c != nil {
				// Go deeper
				currentNode = c
				continue
			}
			// Create child node
			n := newNode(t, search, currentNode, nil, h, ppath, pnames, nil, nil)
			switch t {
			case skind:
				currentNode.children = append(currentNode.children, n)
			case pkind:
				currentNode.paramChild = n
			case akind:
				currentNode.anyChild = n
			}
			currentNode.isLeaf = currentNode.children == nil && currentNode.paramChild == nil && currentNode.anyChild == nil
		} else {
			// Node already exists
			if currentNode.handlers != nil && h != nil {
				return newConflictError(fullPath, currentNode.ppath, currentNode.prefix)
			}

			if t == pkind || t == akind {
				// A wildcard node already occupies this position. Its pname
				// list is the single source of keys used by find() for every
				// route through the node, so the parameter name is binding
				// unless the new route merely forks into a brand-new branch:
				//
				//	 node handler \ new fragment   ends here (h != nil)   descends (h == nil)
				//	 present                        duplicate, rejected     fork only if the
				//	                                                          remainder is new
				//	 absent                         fork                    binding (shared node)
				//
				// A descending route reuses the leaf name when its remainder
				// merges into an existing subtree; when the leaf has no
				// descendants the remainder necessarily opens a new branch and
				// the two routes keep independent param names.
				//
				// pnames holds the names of all wildcards in the new route,
				// while the node stores names up to its own depth, so the name
				// at this node is read by depth index.
				siblingFork := h != nil && currentNode.handlers == nil
				if h == nil && currentNode.handlers != nil {
					siblingFork = !currentNode.covers(suffix)
				}
				if !siblingFork && len(currentNode.pnames) > 0 && len(pnames) >= len(currentNode.pnames) {
					newName := pnames[len(currentNode.pnames)-1]
					if existingName := wildcardName(currentNode); existingName != "" && newName != existingName {
						return newParamNameConflictError(fullPath, currentNode, newName, existingName)
					}
				}
				if h != nil {
					// First route ending on this node: fix the parameter name
					// for this wildcard position.
					currentNode.handlers = h
					currentNode.ppath = ppath
					currentNode.pnames = pnames
				}
			} else if h != nil {
				currentNode.handlers = h
				currentNode.ppath = ppath
				currentNode.pnames = pnames
			}
		}
		return nil
	}
}

// hasDescendants reports whether any route continues below the node.
func (n *node) hasDescendants() bool {
	return len(n.children) > 0 || n.paramChild != nil || n.anyChild != nil
}

// covers reports whether the given suffix (the path remainder immediately
// following this wildcard node) is reachable through this node's descendant
// subtree. A route whose remainder merges into an existing branch keeps
// sharing the wildcard position; a remainder that opens a brand-new branch is
// a sibling fork. The walk mirrors find()'s static > param > any preference.
func (n *node) covers(suffix string) bool {
	if !n.hasDescendants() {
		// Leaf wildcard node: every descending route opens a new branch.
		return false
	}
	cur := n
	search := suffix
	for len(search) > 0 {
		var next *node
		if c := cur.findChild(search[0]); c != nil {
			next = c
		} else if cur.paramChild != nil && cur.paramChild != cur {
			next = cur.paramChild
		} else if cur.anyChild != nil {
			next = cur.anyChild
		} else {
			return false
		}

		if next.kind == skind {
			if len(search) < len(next.prefix) || search[:len(next.prefix)] != next.prefix {
				return false
			}
			search = search[len(next.prefix):]
			cur = next
			continue
		}

		if next.kind == akind {
			// A catch-all absorbs every remaining suffix.
			return true
		}

		// Param node: consume one path segment, then keep walking the suffix.
		cur = next
		if end := strings.IndexByte(search, '/'); end != -1 {
			search = search[end:]
		} else {
			search = ""
		}
	}
	return cur != n && (cur.handlers != nil || cur.hasDescendants())
}

// wildcardName returns the parameter name stored on an existing param/any
// node. Nodes without a registered route of their own (intermediate nodes)
// only keep the single name of the wildcard occupying this position.
func wildcardName(n *node) string {
	if len(n.pnames) > 0 {
		return n.pnames[len(n.pnames)-1]
	}
	return ""
}

// routeConflictError describes a failed registration together with the
// already-registered route that owns the conflicting node, so callers can tell
// where the conflict comes from.
type routeConflictError struct {
	newPath      string
	existPath    string
	nodePrefix   string
	existingName string
	newName      string
}

func newConflictError(newPath, existPath, nodePrefix string) *routeConflictError {
	return &routeConflictError{
		newPath:    newPath,
		existPath:  existPath,
		nodePrefix: nodePrefix,
	}
}

func newParamNameConflictError(newPath string, owner *node, newName, existingName string) *routeConflictError {
	// An intermediate wildcard node does not end a route itself; walk up to
	// the nearest node carrying a registered route so the error can always
	// name the source of the conflict.
	existPath := owner.ppath
	for n := owner.parent; n != nil && existPath == ""; n = n.parent {
		existPath = n.ppath
	}
	return &routeConflictError{
		newPath:      newPath,
		existPath:    existPath,
		nodePrefix:   owner.prefix,
		existingName: existingName,
		newName:      newName,
	}
}

func (e *routeConflictError) Error() string {
	switch {
	case e.existingName != "":
		if e.existPath != "" {
			return fmt.Sprintf("route '%s' uses param name '%s' where existing route '%s' already uses '%s' at node '%s'",
				e.newPath, e.newName, e.existPath, e.existingName, e.nodePrefix)
		}
		return fmt.Sprintf("route '%s' uses param name '%s' where an existing route already uses '%s' at node '%s'",
			e.newPath, e.newName, e.existingName, e.nodePrefix)
	case e.existPath != "":
		return fmt.Sprintf("route '%s' conflicts with existing route '%s' at node '%s'", e.newPath, e.existPath, e.nodePrefix)
	default:
		return fmt.Sprintf("handlers are already registered for path '%s'", e.newPath)
	}
}

// find finds registered handler by method and path, parses URL params and puts params to context
func (r *router) find(path string, paramsPointer *param.Params, unescape bool) (res nodeValue) {
	var (
		cn          = r.root // current node
		search      = path   // current path
		searchIndex = 0
		buf         []byte
		paramIndex  int
	)

	backtrackToNextNodeKind := func(fromKind kind) (nextNodeKind kind, valid bool) {
		previous := cn
		cn = previous.parent
		valid = cn != nil

		// Next node type by priority
		if previous.kind == akind {
			nextNodeKind = skind
		} else {
			nextNodeKind = previous.kind + 1
		}

		if fromKind == skind {
			// when backtracking is done from static kind block we did not change search so nothing to restore
			return
		}

		// restore search to value it was before we move to current node we are backtracking from.
		if previous.kind == skind {
			searchIndex -= len(previous.prefix)
		} else {
			paramIndex--
			// for param/any node.prefix value is always `:` or `*` so we can not deduce searchIndex from that and must use pValue
			// for that index as it would also contain part of path we cut off before moving into node we are backtracking from
			searchIndex -= len((*paramsPointer)[paramIndex].Value)
			(*paramsPointer) = (*paramsPointer)[:paramIndex]
		}
		search = path[searchIndex:]
		return
	}

	// search order: static > param > any
	for {
		if cn.kind == skind {
			if len(search) >= len(cn.prefix) && cn.prefix == search[:len(cn.prefix)] {
				// Continue search
				search = search[len(cn.prefix):]
				searchIndex = searchIndex + len(cn.prefix)
			} else {
				// not equal
				if (len(cn.prefix) == len(search)+1) &&
					(cn.prefix[len(search)]) == '/' && cn.prefix[:len(search)] == search && (cn.handlers != nil || cn.anyChild != nil) {
					res.tsr = true
				}
				// No matching prefix, let's backtrack to the first possible alternative node of the decision path
				nk, ok := backtrackToNextNodeKind(skind)
				if !ok {
					return // No other possibilities on the decision path
				} else if nk == pkind {
					goto Param
				} else {
					// Not found (this should never be possible for static node we are looking currently)
					break
				}
			}
		}
		if search == nilString && len(cn.handlers) != 0 {
			res.handlers = cn.handlers
			break
		}

		// Static node
		if search != nilString {
			// If it can execute that logic, there is handler registered on the current node and search is `/`.
			if search == "/" && cn.handlers != nil {
				res.tsr = true
			}
			if child := cn.findChild(search[0]); child != nil {
				cn = child
				continue
			}
		}

		if search == nilString {
			if cd := cn.findChild('/'); cd != nil && (cd.handlers != nil || cd.anyChild != nil) {
				res.tsr = true
			}
		}

	Param:
		// Param node
		if child := cn.paramChild; search != nilString && child != nil {
			cn = child
			i := strings.Index(search, slash)
			if i == -1 {
				i = len(search)
			}
			(*paramsPointer) = (*paramsPointer)[:(paramIndex + 1)]
			val := search[:i]
			if unescape {
				if v, err := url.QueryUnescape(search[:i]); err == nil {
					val = v
				}
			}
			(*paramsPointer)[paramIndex].Value = val
			paramIndex++
			search = search[i:]
			searchIndex = searchIndex + i
			if search == nilString {
				if cd := cn.findChild('/'); cd != nil && (cd.handlers != nil || cd.anyChild != nil) {
					res.tsr = true
				}
			}
			continue
		}
	Any:
		// Any node
		if child := cn.anyChild; child != nil {
			// If any node is found, use remaining path for paramValues
			cn = child
			(*paramsPointer) = (*paramsPointer)[:(paramIndex + 1)]
			index := len(cn.pnames) - 1
			val := search
			if unescape {
				if v, err := url.QueryUnescape(search); err == nil {
					val = v
				}
			}

			(*paramsPointer)[index].Value = bytesconv.B2s(append(buf, val...))
			// update indexes/search in case we need to backtrack when no handler match is found
			paramIndex++
			searchIndex += len(search)
			search = nilString
			res.handlers = cn.handlers
			break
		}

		// Let's backtrack to the first possible alternative node of the decision path
		nk, ok := backtrackToNextNodeKind(akind)
		if !ok {
			break // No other possibilities on the decision path
		} else if nk == pkind {
			goto Param
		} else if nk == akind {
			goto Any
		} else {
			// Not found
			break
		}
	}

	if cn != nil {
		res.fullPath = cn.ppath
		for i, name := range cn.pnames {
			(*paramsPointer)[i].Key = name
		}
	}

	return
}

func (n *node) findChild(l byte) *node {
	for _, c := range n.children {
		if c.label == l {
			return c
		}
	}
	return nil
}

func (n *node) findChildWithLabel(l byte) *node {
	for _, c := range n.children {
		if c.label == l {
			return c
		}
	}
	if l == paramLabel {
		return n.paramChild
	}
	if l == anyLabel {
		return n.anyChild
	}
	return nil
}

func newNode(t kind, pre string, p *node, child children, mh app.HandlersChain, ppath string, pnames []string, paramChildren, anyChildren *node) *node {
	return &node{
		kind:       t,
		label:      pre[0],
		prefix:     pre,
		parent:     p,
		children:   child,
		ppath:      ppath,
		pnames:     pnames,
		handlers:   mh,
		paramChild: paramChildren,
		anyChild:   anyChildren,
		isLeaf:     child == nil && paramChildren == nil && anyChildren == nil,
	}
}

// nodeValue holds return values of (*Node).getValue method
type nodeValue struct {
	handlers app.HandlersChain
	tsr      bool
	fullPath string
}

// Makes a case-insensitive lookup of the given path and tries to find a handler.
// It returns the case-corrected path and a bool indicating whether the lookup
// was successful.
func (n *node) findCaseInsensitivePath(path string, fixTrailingSlash bool) (ciPath []byte, found bool) {
	ciPath = make([]byte, 0, len(path)+1) // preallocate enough memory
	// Match paramKind.
	if n.label == paramLabel {
		end := 0
		for end < len(path) && path[end] != '/' {
			end++
		}
		ciPath = append(ciPath, path[:end]...)
		if end < len(path) {
			if len(n.children) > 0 {
				path = path[end:]

				goto loop
			}

			if fixTrailingSlash && len(path) == end+1 {
				return ciPath, true
			}
			return
		}

		if n.handlers != nil {
			return ciPath, true
		}
		if fixTrailingSlash && len(n.children) == 1 {
			// No handle found. Check if a handle for this path with(without) a trailing slash exists
			n = n.children[0]
			if n.prefix == "/" && n.handlers != nil {
				return append(ciPath, '/'), true
			}
		}
		return
	}

	// Match allKind.
	if n.label == anyLabel {
		return append(ciPath, path...), true
	}

	// Match static kind.
	if len(path) >= len(n.prefix) && strings.EqualFold(path[:len(n.prefix)], n.prefix) {
		path = path[len(n.prefix):]
		ciPath = append(ciPath, n.prefix...)

		if len(path) == 0 {
			if n.handlers != nil {
				return ciPath, true
			}
			// No handle found.
			// Try to fix the path by adding a trailing slash.
			if fixTrailingSlash {
				for i := 0; i < len(n.children); i++ {
					if n.children[i].label == '/' {
						n = n.children[i]
						if (len(n.prefix) == 1 && n.handlers != nil) ||
							(n.prefix == "*" && n.children[0].handlers != nil) {
							return append(ciPath, '/'), true
						}
						return
					}
				}
			}
			return
		}
	} else if fixTrailingSlash {
		// Nothing found.
		// Try to fix the path by adding / removing a trailing slash.
		if path == "/" {
			return ciPath, true
		}
		if len(path)+1 == len(n.prefix) && n.prefix[len(path)] == '/' &&
			strings.EqualFold(path, n.prefix[:len(path)]) &&
			n.handlers != nil {
			return append(ciPath, n.prefix...), true
		}
	}

loop:
	// First match static kind.
	for _, node := range n.children {
		if unicode.ToLower(rune(path[0])) == unicode.ToLower(rune(node.label)) {
			out, found := node.findCaseInsensitivePath(path, fixTrailingSlash)
			if found {
				return append(ciPath, out...), true
			}
		}
	}

	if n.paramChild != nil {
		out, found := n.paramChild.findCaseInsensitivePath(path, fixTrailingSlash)
		if found {
			return append(ciPath, out...), true
		}
	}

	if n.anyChild != nil {
		out, found := n.anyChild.findCaseInsensitivePath(path, fixTrailingSlash)
		if found {
			return append(ciPath, out...), true
		}
	}

	// Nothing found. We can recommend to redirect to the same URL
	// without a trailing slash if a leaf exists for that path
	found = fixTrailingSlash && path == "/" && n.handlers != nil
	return
}
