package scanner

import (
	"bufio"
	"context"
	"os/exec"
	"regexp"
	"strconv"

	"scanner/internal/models"
)

type MasscanRunner struct{}

func NewMasscanRunner() *MasscanRunner {
	return &MasscanRunner{}
}

func (m *MasscanRunner) Run(ctx context.Context, task models.ScanTask, onResult func(ip, port string), onProgress func(percent string)) error {
	rateStr := strconv.Itoa(task.Rate)
	// 使用 docker run 启动临时容器执行 masscan
	cmd := exec.CommandContext(ctx,
		"docker", "run",
		"--rm",                // 扫描结束后自动删除临时容器
		"--cap-add=NET_ADMIN", // 赋予网卡管理权限
		"--cap-add=NET_RAW",   // 赋予原始套接字发包权限
		"my-masscan",          // 刚才打包的镜像名称
		"masscan", task.Target, "-p", task.Ports, "--rate", rateStr,
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return err
	}

	if err := cmd.Start(); err != nil {
		return err
	}

	resultRegex := regexp.MustCompile(`Discovered open port (\d+)/(?:tcp|udp) on ([\d\.]+)`)
	progressRegex := regexp.MustCompile(`([\d\.]+)% done`)

	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			matches := resultRegex.FindStringSubmatch(scanner.Text())
			if len(matches) == 3 {
				onResult(matches[2], matches[1])
			}
		}
	}()

	go func() {
		scanner := bufio.NewScanner(stderr)
		for scanner.Scan() {
			matches := progressRegex.FindStringSubmatch(scanner.Text())
			if len(matches) == 2 {
				onProgress(matches[1] + "%")
			}
		}
	}()

	return cmd.Wait()
}
