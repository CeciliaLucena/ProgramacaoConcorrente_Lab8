package main

import (
	"encoding/gob"
	"fmt"
	"log"
	"net"
)

type StoreReq struct {
	ClientIP string
	Hashes   []int
}

type UpdateReq struct {
	ClientIP string
	Hash     int
}

type QueryReq struct {
	Hash     int
	RespChan chan []string
}

type Server struct {
	hashMap    map[int][]string
	clientData map[string][]int

	storeCh      chan StoreReq
	createCh     chan UpdateReq
	deleteCh     chan UpdateReq
	queryCh      chan QueryReq
	disconnectCh chan string
}

func NewServer() *Server {
	return &Server{
		hashMap:      make(map[int][]string),
		clientData:   make(map[string][]int),
		storeCh:      make(chan StoreReq),
		createCh:     make(chan UpdateReq),
		deleteCh:     make(chan UpdateReq),
		queryCh:      make(chan QueryReq),
		disconnectCh: make(chan string),
	}
}

func (s *Server) Run() {
	for {
		select {
		case req := <-s.storeCh:
			for _, hash := range req.Hashes {
				if _, exists := s.hashMap[hash]; !exists {
					s.hashMap[hash] = []string{}
				}
				s.hashMap[hash] = append(s.hashMap[hash], req.ClientIP)
				s.clientData[req.ClientIP] = append(s.clientData[req.ClientIP], hash)
			}
			printHashMap(s.hashMap)

		case req := <-s.createCh:
			if _, exists := s.hashMap[req.Hash]; !exists {
				s.hashMap[req.Hash] = []string{}
			}
			s.hashMap[req.Hash] = append(s.hashMap[req.Hash], req.ClientIP)
			s.clientData[req.ClientIP] = append(s.clientData[req.ClientIP], req.Hash)
			fmt.Printf("File created by %s: Hash %d\n", req.ClientIP, req.Hash)

		case req := <-s.deleteCh:
			if ips, exists := s.hashMap[req.Hash]; exists {
				for i, ip := range ips {
					if ip == req.ClientIP {
						s.hashMap[req.Hash] = append(ips[:i], ips[i+1:]...)
						break
					}
				}
				if len(s.hashMap[req.Hash]) == 0 {
					delete(s.hashMap, req.Hash)
				}
			}
			s.clientData[req.ClientIP] = removeFromSlice(s.clientData[req.ClientIP], req.Hash)
			fmt.Printf("File deleted by %s: Hash %d\n", req.ClientIP, req.Hash)

		case req := <-s.queryCh:
			ips := s.hashMap[req.Hash]

			result := make([]string, len(ips))
			copy(result, ips)
			req.RespChan <- result

		case clientIP := <-s.disconnectCh:
			s.cleanupClientData(clientIP)
		}
	}
}

func (s *Server) handleConnection(conn net.Conn) {
	clientIP := conn.RemoteAddr().String()
	defer func() {
		s.disconnectCh <- clientIP
		conn.Close()
	}()

	for {
		var requestType string
		decoder := gob.NewDecoder(conn)
		if err := decoder.Decode(&requestType); err != nil {
			if err.Error() == "EOF" {
				log.Println("Client disconnected")
				return
			}
			log.Println("Error decoding request type:", err)
			return
		}

		switch requestType {
		case "store":
			s.handleStoreRequest(conn, decoder, clientIP)
		case "create":
			s.handleCreateRequest(conn, decoder, clientIP)
		case "delete":
			s.handleDeleteRequest(conn, decoder, clientIP)
		case "query":
			s.handleQueryRequest(conn, decoder)
		default:
			log.Println("Unknown request type:", requestType)
		}
	}
}

func (s *Server) handleStoreRequest(conn net.Conn, decoder *gob.Decoder, clientIP string) {
	var clientHashes []int
	if err := decoder.Decode(&clientHashes); err != nil {
		log.Println("Error decoding data:", err)
		return
	}
	s.storeCh <- StoreReq{ClientIP: clientIP, Hashes: clientHashes}
}

func (s *Server) handleCreateRequest(conn net.Conn, decoder *gob.Decoder, clientIP string) {
	var fileHash int
	if err := decoder.Decode(&fileHash); err != nil {
		log.Println("Error decoding file hash:", err)
		return
	}
	s.createCh <- UpdateReq{ClientIP: clientIP, Hash: fileHash}
}

func (s *Server) handleDeleteRequest(conn net.Conn, decoder *gob.Decoder, clientIP string) {
	var fileHash int
	if err := decoder.Decode(&fileHash); err != nil {
		log.Println("Error decoding file hash:", err)
		return
	}
	s.deleteCh <- UpdateReq{ClientIP: clientIP, Hash: fileHash}
}

func (s *Server) handleQueryRequest(conn net.Conn, decoder *gob.Decoder) {
	var hash int
	if err := decoder.Decode(&hash); err != nil {
		log.Println("Error decoding hash:", err)
		return
	}

	respChan := make(chan []string)
	s.queryCh <- QueryReq{Hash: hash, RespChan: respChan}

	ips := <-respChan

	encoder := gob.NewEncoder(conn)
	encoder.Encode(ips)
}

func (s *Server) cleanupClientData(clientIP string) {
	hashes, exists := s.clientData[clientIP]
	if !exists {
		return
	}

	for _, hash := range hashes {
		ips := s.hashMap[hash]
		for i, ip := range ips {
			if ip == clientIP {
				s.hashMap[hash] = append(ips[:i], ips[i+1:]...)
				break
			}
		}

		if len(s.hashMap[hash]) == 0 {
			delete(s.hashMap, hash)
		}
	}

	delete(s.clientData, clientIP)
	log.Printf("Cleaned up data for client: %s\n", clientIP)
}

func printHashMap(hashMap map[int][]string) {
	fmt.Println("Hash Map:")
	for hash, ips := range hashMap {
		fmt.Printf("Hash: %d\n", hash)
		fmt.Println("  IPs:")
		for _, ip := range ips {
			fmt.Printf("    %s\n", ip)
		}
	}
}

func removeFromSlice(slice []int, val int) []int {
	for i, v := range slice {
		if v == val {
			return append(slice[:i], slice[i+1:]...)
		}
	}
	return slice
}

func main() {
	server := NewServer()

	go server.Run()

	ln, err := net.Listen("tcp", ":8080")
	if err != nil {
		log.Fatal(err)
	}
	defer ln.Close()

	fmt.Println("Server is listening on port 8080...")

	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Println("Error accepting connection:", err)
			continue
		}
		go server.handleConnection(conn)
	}
}