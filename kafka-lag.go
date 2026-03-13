package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/IBM/sarama"
)

// ConsumerGroupInfo 存储消费者组信息
type ConsumerGroupInfo struct {
	Group         string
	Topic         string
	Partition     int32
	CurrentOffset int64
	LatestOffset  int64
	Lag           int64
	ConsumerID    string
}

func main() {
	// 命令行参数 - 修改默认broker为188.20.41.14:8081
	var (
		brokers = flag.String("brokers", "188.20.41.14:8081", "Kafka broker列表，多个用逗号分隔")
		group   = flag.String("group", "", "指定消费者组（为空则显示所有组）")
		topic   = flag.String("topic", "t_zgjd_atc4029", "指定主题（默认为t_zgjd_atc4029）")
		timeout = flag.Duration("timeout", 10*time.Second, "连接超时时间")
		verbose = flag.Bool("verbose", false, "显示详细信息")
	)
	flag.Parse()

	fmt.Println("Kafka积压量监控工具")
	fmt.Println(strings.Repeat("=", 60))
	fmt.Printf("Brokers: %s\n", *brokers)
	fmt.Printf("主题: %s\n", *topic)
	fmt.Printf("时间: %s\n", time.Now().Format("2006-01-02 15:04:05"))
	fmt.Println(strings.Repeat("=", 60))

	// 配置Kafka客户端
	config := sarama.NewConfig()
	// 尝试多个Kafka版本以适应不同的服务器
	config.Version = sarama.V2_6_0_0
	config.Consumer.Return.Errors = true
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Net.DialTimeout = *timeout
	config.Net.ReadTimeout = *timeout
	config.Net.WriteTimeout = *timeout
	config.Metadata.Full = true
	config.Metadata.Retry.Max = 3
	config.Metadata.Retry.Backoff = 1 * time.Second

	// 创建客户端
	brokerList := strings.Split(*brokers, ",")
	fmt.Printf("正在连接Kafka brokers: %v\n", brokerList)

	client, err := sarama.NewClient(brokerList, config)
	if err != nil {
		log.Fatalf("创建Kafka客户端失败: %v\n\n可能的原因:\n1. Kafka服务器地址不正确\n2. Kafka服务未启动\n3. 防火墙阻止了连接\n4. Kafka版本不兼容", err)
	}
	defer client.Close()

	// 获取并显示已连接的broker信息
	connectedBrokers := client.Brokers()
	fmt.Printf("成功连接到 %d 个broker:\n", len(connectedBrokers))
	for _, b := range connectedBrokers {
		fmt.Printf("  - %s (ID: %d)\n", b.Addr(), b.ID())
	}

	// 创建管理员客户端
	admin, err := sarama.NewClusterAdminFromClient(client)
	if err != nil {
		log.Fatalf("创建管理员客户端失败: %v", err)
	}
	defer admin.Close()

	// 获取所有消费者组
	var groups []string
	if *group != "" {
		groups = []string{*group}
	} else {
		groups, err = listConsumerGroups(admin)
		if err != nil {
			log.Printf("获取消费者组列表失败: %v (这可能是正常的，如果没有消费者组)", err)
			groups = []string{}
		}
	}

	fmt.Printf("找到 %d 个消费者组\n", len(groups))

	// 获取所有主题
	var topics []string
	if *topic != "" {
		topics = []string{*topic}
	} else {
		topics, err = client.Topics()
		if err != nil {
			log.Fatalf("获取主题列表失败: %v", err)
		}
	}

	// 创建主题映射
	topicMap := make(map[string]bool)
	for _, t := range topics {
		topicMap[t] = true
		fmt.Printf("关注主题: %s\n", t)
	}

	// 创建上下文
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 处理中断信号
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigChan
		fmt.Println("\n收到中断信号，正在退出...")
		cancel()
	}()

	// 收集积压信息
	allLags := make([]ConsumerGroupInfo, 0)
	totalLag := int64(0)

	for _, groupName := range groups {
		select {
		case <-ctx.Done():
			return
		default:
		}

		fmt.Printf("\n处理消费者组: %s\n", groupName)

		// 获取消费者组描述
		groupDesc, err := admin.DescribeConsumerGroups([]string{groupName})
		if err != nil {
			log.Printf("获取消费者组 [%s] 信息失败: %v", groupName, err)
			continue
		}

		if len(groupDesc) == 0 {
			continue
		}

		fmt.Printf("  组状态: %s\n", groupDesc[0].State)

		// 只处理稳定状态的消费者组
		if groupDesc[0].State != "Stable" && groupDesc[0].State != "Empty" {
			if *verbose {
				log.Printf("消费者组 [%s] 状态为 %s，跳过", groupName, groupDesc[0].State)
			}
			continue
		}

		// 获取消费者组的消费偏移量
		groupOffsets, err := admin.ListConsumerGroupOffsets(groupName, nil)
		if err != nil {
			log.Printf("获取消费者组 [%s] 偏移量失败: %v", groupName, err)
			continue
		}

		// 遍历每个主题分区
		for topicName, partitions := range groupOffsets.Blocks {
			// 如果指定了主题且不匹配，跳过
			if *topic != "" && topicName != *topic {
				continue
			}

			// 检查主题是否在我们关注的列表中
			if !topicMap[topicName] {
				continue
			}

			fmt.Printf("  处理主题: %s, 分区数: %d\n", topicName, len(partitions))

			for partitionID, offsetInfo := range partitions {
				select {
				case <-ctx.Done():
					return
				default:
				}

				// 获取分区的最新偏移量
				latestOffset, err := client.GetOffset(topicName, partitionID, sarama.OffsetNewest)
				if err != nil {
					log.Printf("获取主题 %s 分区 %d 最新偏移量失败: %v", topicName, partitionID, err)
					continue
				}

				// 计算积压量
				currentOffset := offsetInfo.Offset
				lag := latestOffset - currentOffset
				if lag < 0 {
					lag = 0
				}

				// 查找消费者ID
				consumerID := ""
				if len(groupDesc) > 0 && len(groupDesc[0].Members) > 0 {
					for _, member := range groupDesc[0].Members {
						if assignment, err := member.GetMemberAssignment(); err == nil {
							for topic, parts := range assignment.Topics {
								if topic == topicName {
									for _, part := range parts {
										if part == partitionID {
											consumerID = member.ClientId
											break
										}
									}
								}
							}
						}
					}
				}

				info := ConsumerGroupInfo{
					Group:         groupName,
					Topic:         topicName,
					Partition:     partitionID,
					CurrentOffset: currentOffset,
					LatestOffset:  latestOffset,
					Lag:           lag,
					ConsumerID:    consumerID,
				}
				allLags = append(allLags, info)
				totalLag += lag

				if *verbose {
					fmt.Printf("    分区 %d: 当前偏移=%d, 最新偏移=%d, 积压=%d\n",
						partitionID, currentOffset, latestOffset, lag)
				}
			}
		}
	}

	// 排序
	sort.Slice(allLags, func(i, j int) bool {
		if allLags[i].Group != allLags[j].Group {
			return allLags[i].Group < allLags[j].Group
		}
		if allLags[i].Topic != allLags[j].Topic {
			return allLags[i].Topic < allLags[j].Topic
		}
		return allLags[i].Partition < allLags[j].Partition
	})

	// 输出结果
	fmt.Println("\n" + strings.Repeat("=", 120))
	if len(allLags) == 0 {
		fmt.Println("没有找到任何积压信息")
		fmt.Println("\n可能的原因:")
		fmt.Println("1. 没有活动的消费者组")
		fmt.Println("2. 主题不存在或没有数据")
		fmt.Println("3. 消费者组没有提交偏移量")
		fmt.Println("4. Kafka服务器需要认证")
		return
	}

	fmt.Printf("\n%-30s %-20s %-10s %-15s %-15s %-10s %s\n",
		"消费者组", "主题", "分区", "当前偏移", "最新偏移", "积压量", "消费者ID")
	fmt.Println(strings.Repeat("-", 120))

	groupTotal := make(map[string]int64)
	for _, lag := range allLags {
		fmt.Printf("%-30s %-20s %-10d %-15d %-15d %-10d %s\n",
			lag.Group,
			lag.Topic,
			lag.Partition,
			lag.CurrentOffset,
			lag.LatestOffset,
			lag.Lag,
			lag.ConsumerID,
		)
		groupTotal[lag.Group] += lag.Lag
	}

	fmt.Println(strings.Repeat("=", 120))
	fmt.Printf("总计积压量: %d\n", totalLag)

	// 按组显示汇总
	if len(groupTotal) > 1 {
		fmt.Println("\n按消费者组汇总:")
		for group, lag := range groupTotal {
			fmt.Printf("  %-30s: %d\n", group, lag)
		}
	}

	// 显示建议
	if totalLag > 1000 {
		fmt.Printf("\n⚠️  警告: 积压量超过1000 (%d)，建议检查消费者处理能力\n", totalLag)
	} else if totalLag > 0 {
		fmt.Printf("\nℹ️  信息: 当前积压量 %d\n", totalLag)
	} else {
		fmt.Printf("\n✅ 没有积压，所有消息都已处理\n")
	}
}

// listConsumerGroups 获取所有消费者组
func listConsumerGroups(admin sarama.ClusterAdmin) ([]string, error) {
	groups, err := admin.ListConsumerGroups()
	if err != nil {
		return nil, err
	}

	result := make([]string, 0, len(groups))
	for group := range groups {
		result = append(result, group)
	}
	sort.Strings(result)
	return result, nil
}
