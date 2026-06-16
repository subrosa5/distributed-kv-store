// kvctl is a command-line client for the distributed KV store.
//
// Usage:
//
//	kvctl [--addr http://localhost:8001] <command> [args]
//
// Commands:
//
//	get    <key>           Retrieve a value
//	set    <key> <value>   Store a key-value pair
//	delete <key>           Remove a key
//	list                   List all keys
//	status                 Show cluster status
//	log                    Dump the Raft log
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
)

var addr = flag.String("addr", "http://localhost:8001", "node HTTP address")

func main() {
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(1)
	}

	base := strings.TrimRight(*addr, "/")
	cmd := args[0]

	switch cmd {
	case "get":
		require(args, 2, "get <key>")
		get(base, args[1])
	case "set":
		require(args, 3, "set <key> <value>")
		set(base, args[1], args[2])
	case "delete", "del":
		require(args, 2, "delete <key>")
		del(base, args[1])
	case "list", "ls":
		list(base)
	case "status":
		status(base)
	case "log":
		raftlog(base)
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", cmd)
		usage()
		os.Exit(1)
	}
}

func get(base, key string) {
	resp := must(http.Get(base + "/api/keys/" + key))
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		fmt.Fprintf(os.Stderr, "key %q not found\n", key)
		os.Exit(1)
	}
	var m map[string]string
	json.NewDecoder(resp.Body).Decode(&m)
	fmt.Println(m["value"])
}

func set(base, key, value string) {
	body := fmt.Sprintf(`{"value":%q}`, value)
	req, _ := http.NewRequest(http.MethodPut, base+"/api/keys/"+key, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp := must(http.DefaultClient.Do(req))
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		io.Copy(os.Stderr, resp.Body)
		os.Exit(1)
	}
	fmt.Printf("OK: set %q\n", key)
}

func del(base, key string) {
	req, _ := http.NewRequest(http.MethodDelete, base+"/api/keys/"+key, nil)
	resp := must(http.DefaultClient.Do(req))
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		io.Copy(os.Stderr, resp.Body)
		os.Exit(1)
	}
	fmt.Printf("OK: deleted %q\n", key)
}

func list(base string) {
	resp := must(http.Get(base + "/api/keys"))
	defer resp.Body.Close()
	var m map[string]any
	json.NewDecoder(resp.Body).Decode(&m)
	keys, _ := m["keys"].([]any)
	if len(keys) == 0 {
		fmt.Println("(empty)")
		return
	}
	for _, k := range keys {
		fmt.Println(k)
	}
}

func status(base string) {
	resp := must(http.Get(base + "/api/status"))
	defer resp.Body.Close()
	var m map[string]any
	json.NewDecoder(resp.Body).Decode(&m)
	prettyPrint(m)
}

func raftlog(base string) {
	resp := must(http.Get(base + "/api/log"))
	defer resp.Body.Close()
	var entries []map[string]any
	json.NewDecoder(resp.Body).Decode(&entries)
	for _, e := range entries {
		cmd, _ := e["command"].(map[string]any)
		fmt.Printf("idx=%-4v term=%-3v  %s  key=%v  value=%v\n",
			e["index"], e["term"],
			cmd["op"], cmd["key"], cmd["value"])
	}
}

func prettyPrint(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

func must(resp *http.Response, err error) *http.Response {
	if err != nil {
		fmt.Fprintf(os.Stderr, "request failed: %v\n", err)
		os.Exit(1)
	}
	return resp
}

func require(args []string, n int, usage string) {
	if len(args) < n {
		fmt.Fprintf(os.Stderr, "usage: kvctl %s\n", usage)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `kvctl — distributed KV store CLI

Usage:
  kvctl [--addr http://localhost:8001] <command> [args]

Commands:
  get    <key>           Retrieve a value
  set    <key> <value>   Store a key-value pair
  delete <key>           Remove a key
  list                   List all keys
  status                 Show cluster node status
  log                    Dump the Raft log

Flags:
`)
	flag.PrintDefaults()
}
