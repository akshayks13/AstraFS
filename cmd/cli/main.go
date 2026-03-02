package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// ANSI colors
const (
	Reset  = "\033[0m"
	Bold   = "\033[1m"
	Red    = "\033[31m"
	Green  = "\033[32m"
	Yellow = "\033[33m"
	Cyan   = "\033[36m"
	Dim    = "\033[2m"
)

var (
	nodeAddr string
	client   = &http.Client{Timeout: 10 * time.Second}
	scanner  *bufio.Scanner
)

func main() {
	nodeAddr = "localhost:8001"
	if len(os.Args) > 1 {
		nodeAddr = os.Args[1]
	}

	scanner = bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 1024*1024), 1024*1024) // 1MB buffer for large inputs

	clearScreen()
	printBanner()

	for {
		printMenu()
		choice := prompt(Cyan + "  Enter choice" + Reset)

		switch choice {
		case "1":
			doUpload()
		case "2":
			doListFiles()
		case "3":
			doDownload()
		case "4":
			doViewFile()
		case "5":
			doEditFile()
		case "6":
			doFileInfo()
		case "7":
			doDeleteFile()
		case "8":
			doLockFile()
		case "9":
			doUnlockFile()
		case "10":
			doStatus()
		case "11":
			doMetadata()
		case "12":
			doChunks()
		case "13":
			doRaftLog()
		case "14":
			doHealth()
		case "15":
			doSwitchNode()
		case "0", "q", "quit", "exit":
			fmt.Println()
			fmt.Println(Green + "  Goodbye! 👋" + Reset)
			fmt.Println()
			return
		default:
			fmt.Println(Red + "  Invalid option. Try again." + Reset)
		}

		fmt.Println()
		promptContinue()
	}
}

func clearScreen() {
	fmt.Print("\033[H\033[2J")
}

func printBanner() {
	fmt.Println()
	fmt.Println(Cyan + "  ╔═══════════════════════════════════════════════════╗" + Reset)
	fmt.Println(Cyan + "  ║" + Reset + Bold + "          AstraFS Interactive CLI               " + Reset + Cyan + "  ║" + Reset)
	fmt.Println(Cyan + "  ║" + Reset + Dim + "    Distributed File System Control Panel       " + Reset + Cyan + "  ║" + Reset)
	fmt.Println(Cyan + "  ╚═══════════════════════════════════════════════════╝" + Reset)
	fmt.Println()
	fmt.Printf("  Connected to: %s%s%s\n", Green, nodeAddr, Reset)
	fmt.Println()
}

func printMenu() {
	fmt.Println()
	fmt.Println(Bold + "  ┌─── File Operations ──────────────────────────────┐" + Reset)
	fmt.Printf("  │  %s1%s  Upload a file          %s8%s  Lock a file       │\n", Green, Reset, Green, Reset)
	fmt.Printf("  │  %s2%s  List all files          %s9%s  Unlock a file     │\n", Green, Reset, Green, Reset)
	fmt.Printf("  │  %s3%s  Download a file                               │\n", Green, Reset)
	fmt.Printf("  │  %s4%s  View file content                             │\n", Green, Reset)
	fmt.Printf("  │  %s5%s  Edit a file                                   │\n", Green, Reset)
	fmt.Printf("  │  %s6%s  File info (metadata)                          │\n", Green, Reset)
	fmt.Printf("  │  %s7%s  Delete a file                                 │\n", Green, Reset)
	fmt.Println(Bold + "  ├─── Cluster Inspection ──────────────────────────-┤" + Reset)
	fmt.Printf("  │  %s10%s  Node status            %s14%s  Health check     │\n", Green, Reset, Green, Reset)
	fmt.Printf("  │  %s11%s  View metadata           %s15%s  Switch node     │\n", Green, Reset, Green, Reset)
	fmt.Printf("  │  %s12%s  View chunks                                  │\n", Green, Reset)
	fmt.Printf("  │  %s13%s  Raft consensus log                           │\n", Green, Reset)
	fmt.Println(Bold + "  ├────────────────────────────────────────────────-─┤" + Reset)
	fmt.Printf("  │  %s0%s   Exit                                         │\n", Red, Reset)
	fmt.Println(Bold + "  └─────────────────────────────────────────────────-┘" + Reset)
}

func prompt(label string) string {
	fmt.Printf("%s: ", label)
	scanner.Scan()
	return strings.TrimSpace(scanner.Text())
}

func promptContinue() {
	fmt.Print(Dim + "  Press Enter to continue..." + Reset)
	scanner.Scan()
}

// ---- File Operations ----

func doUpload() {
	filePath := prompt("  File path to upload")
	if filePath == "" {
		fmt.Println(Red + "  No file specified." + Reset)
		return
	}

	// Check file exists
	if _, err := os.Stat(filePath); os.IsNotExist(err) {
		fmt.Printf(Red+"  File '%s' not found."+Reset+"\n", filePath)
		return
	}

	fmt.Printf(Cyan+"  Uploading %s..."+Reset+"\n", filePath)

	// Build multipart form
	file, err := os.Open(filePath)
	if err != nil {
		fmt.Printf(Red+"  Error: %v"+Reset+"\n", err)
		return
	}
	defer file.Close()

	// Use pipe for multipart
	pr, pw := io.Pipe()
	writer := NewMultipartWriter(pw, filePath, file)

	req, _ := http.NewRequest("POST", baseURL()+"/upload", pr)
	req.Header.Set("Content-Type", writer.ContentType())

	go writer.Write()

	resp, err := client.Do(req)
	if err != nil {
		fmt.Printf(Red+"  Connection error: %v"+Reset+"\n", err)
		return
	}
	defer resp.Body.Close()
	printJSONResponse(resp.Body)
}

func doListFiles() {
	fetchAndPrint("/files?format=text")
}

func doDownload() {
	fileName := prompt("  Filename to download")
	if fileName == "" {
		return
	}
	outputName := prompt("  Save as (Enter for same name)")
	if outputName == "" {
		outputName = fileName
	}

	resp, err := client.Get(baseURL() + "/download/" + fileName)
	if err != nil {
		fmt.Printf(Red+"  Error: %v"+Reset+"\n", err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		fmt.Printf(Red+"  Error: %s"+Reset+"\n", string(body))
		return
	}

	outFile, err := os.Create(outputName)
	if err != nil {
		fmt.Printf(Red+"  Error creating file: %v"+Reset+"\n", err)
		return
	}
	defer outFile.Close()

	n, _ := io.Copy(outFile, resp.Body)
	fmt.Printf(Green+"  ✓ Downloaded %s (%d bytes) → %s"+Reset+"\n", fileName, n, outputName)
}

func doViewFile() {
	fileName := prompt("  Filename to view")
	if fileName == "" {
		return
	}
	fetchAndPrint("/file/" + fileName + "?format=text")
}

func doEditFile() {
	fileName := prompt("  Filename to edit")
	if fileName == "" {
		return
	}

	fmt.Println(Cyan + "  Enter new content (then press Enter):" + Reset)
	content := prompt("  ")

	if content == "" {
		fmt.Println(Red + "  Empty content, cancelled." + Reset)
		return
	}

	req, _ := http.NewRequest("PUT", baseURL()+"/file/"+fileName, strings.NewReader(content))
	resp, err := client.Do(req)
	if err != nil {
		fmt.Printf(Red+"  Error: %v"+Reset+"\n", err)
		return
	}
	defer resp.Body.Close()
	printJSONResponse(resp.Body)
}

func doFileInfo() {
	fileName := prompt("  Filename")
	if fileName == "" {
		return
	}
	fetchAndPrint("/file/" + fileName + "/info?format=text")
}

func doDeleteFile() {
	fileName := prompt("  Filename to delete")
	if fileName == "" {
		return
	}
	confirm := prompt(Yellow + "  Are you sure? (y/n)" + Reset)
	if confirm != "y" && confirm != "Y" {
		fmt.Println("  Cancelled.")
		return
	}

	req, _ := http.NewRequest("DELETE", baseURL()+"/delete/"+fileName, nil)
	resp, err := client.Do(req)
	if err != nil {
		fmt.Printf(Red+"  Error: %v"+Reset+"\n", err)
		return
	}
	defer resp.Body.Close()
	printJSONResponse(resp.Body)
}

func doLockFile() {
	fileName := prompt("  Filename to lock")
	if fileName == "" {
		return
	}
	resp, err := client.Post(baseURL()+"/lock/"+fileName, "", nil)
	if err != nil {
		fmt.Printf(Red+"  Error: %v"+Reset+"\n", err)
		return
	}
	defer resp.Body.Close()
	printJSONResponse(resp.Body)
}

func doUnlockFile() {
	fileName := prompt("  Filename to unlock")
	if fileName == "" {
		return
	}
	resp, err := client.Post(baseURL()+"/unlock/"+fileName, "", nil)
	if err != nil {
		fmt.Printf(Red+"  Error: %v"+Reset+"\n", err)
		return
	}
	defer resp.Body.Close()
	printJSONResponse(resp.Body)
}

// ---- Cluster Inspection ----

func doStatus() {
	fetchAndPrint("/status?format=text")
}

func doMetadata() {
	fetchAndPrint("/metadata?format=text")
}

func doChunks() {
	fetchAndPrint("/chunks?format=text")
}

func doRaftLog() {
	fetchAndPrint("/raft/log?format=text")
}

func doHealth() {
	fetchAndPrint("/health?format=text")
}

func doSwitchNode() {
	fmt.Printf("  Current node: %s%s%s\n", Green, nodeAddr, Reset)
	fmt.Println(Dim + "  Common options: localhost:8001, localhost:8002, localhost:8003" + Reset)
	newAddr := prompt("  New node address")
	if newAddr == "" {
		return
	}
	nodeAddr = newAddr
	fmt.Printf(Green+"  ✓ Switched to %s"+Reset+"\n", nodeAddr)
}

// ---- Helpers ----

func baseURL() string {
	return "http://" + nodeAddr
}

func fetchAndPrint(path string) {
	resp, err := client.Get(baseURL() + path)
	if err != nil {
		fmt.Printf(Red+"  Connection error: %v"+Reset+"\n", err)
		fmt.Println(Dim + "  Is the node running?" + Reset)
		return
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	contentType := resp.Header.Get("Content-Type")

	if strings.Contains(contentType, "text/plain") {
		fmt.Print(string(body))
	} else {
		// Pretty print JSON
		var obj interface{}
		if err := json.Unmarshal(body, &obj); err == nil {
			pretty, _ := json.MarshalIndent(obj, "  ", "  ")
			fmt.Println("  " + string(pretty))
		} else {
			fmt.Print(string(body))
		}
	}
}

func printJSONResponse(body io.Reader) {
	data, _ := io.ReadAll(body)
	var obj map[string]interface{}
	if err := json.Unmarshal(data, &obj); err == nil {
		if success, ok := obj["success"].(bool); ok && success {
			pretty, _ := json.MarshalIndent(obj["data"], "  ", "  ")
			fmt.Println(Green + "  ✓ Success:" + Reset)
			fmt.Println("  " + string(pretty))
		} else {
			errMsg, _ := obj["error"].(string)
			fmt.Printf(Red+"  ✗ Error: %s"+Reset+"\n", errMsg)
		}
	} else {
		fmt.Println(string(data))
	}
}

// ---- Multipart Upload Helper ----

// MultipartWriter handles writing multipart form data via a pipe.
type MultipartWriter struct {
	pw       *io.PipeWriter
	filePath string
	file     *os.File
	boundary string
}

func NewMultipartWriter(pw *io.PipeWriter, filePath string, file *os.File) *MultipartWriter {
	return &MultipartWriter{
		pw:       pw,
		filePath: filePath,
		file:     file,
		boundary: "----AstraFSBoundary",
	}
}

func (m *MultipartWriter) ContentType() string {
	return "multipart/form-data; boundary=" + m.boundary
}

func (m *MultipartWriter) Write() {
	defer m.pw.Close()

	// Extract just the filename from the path
	fileName := m.filePath
	parts := strings.Split(fileName, "/")
	fileName = parts[len(parts)-1]

	// Write multipart header
	fmt.Fprintf(m.pw, "--%s\r\n", m.boundary)
	fmt.Fprintf(m.pw, "Content-Disposition: form-data; name=\"file\"; filename=\"%s\"\r\n", fileName)
	fmt.Fprintf(m.pw, "Content-Type: application/octet-stream\r\n\r\n")

	// Write file content
	io.Copy(m.pw, m.file)

	// Write closing boundary
	fmt.Fprintf(m.pw, "\r\n--%s--\r\n", m.boundary)
}
