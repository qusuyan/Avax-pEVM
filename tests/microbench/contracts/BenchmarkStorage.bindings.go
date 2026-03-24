// Code generated - DO NOT EDIT.
// This file is a generated binding and any manual changes will be lost.

package contracts

import (
	"errors"
	"math/big"
	"strings"

	ethereum "github.com/ava-labs/libevm"
	"github.com/ava-labs/libevm/accounts/abi"
	"github.com/ava-labs/libevm/accounts/abi/bind"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/event"
)

// Reference imports to suppress errors if they are not otherwise used.
var (
	_ = errors.New
	_ = big.NewInt
	_ = strings.NewReader
	_ = ethereum.NotFound
	_ = bind.Bind
	_ = common.Big1
	_ = types.BloomLookup
	_ = event.NewSubscription
	_ = abi.ConvertType
)

// BenchmarkStorageMetaData contains all meta data concerning the BenchmarkStorage contract.
var BenchmarkStorageMetaData = &bind.MetaData{
	ABI: "[{\"inputs\":[{\"internalType\":\"uint256[]\",\"name\":\"slotIds\",\"type\":\"uint256[]\"},{\"internalType\":\"uint256\",\"name\":\"delta\",\"type\":\"uint256\"}],\"name\":\"incrementSlots\",\"outputs\":[],\"stateMutability\":\"nonpayable\",\"type\":\"function\"},{\"inputs\":[{\"internalType\":\"uint256[]\",\"name\":\"slotIds\",\"type\":\"uint256[]\"}],\"name\":\"readSlots\",\"outputs\":[{\"internalType\":\"uint256\",\"name\":\"sum\",\"type\":\"uint256\"}],\"stateMutability\":\"view\",\"type\":\"function\"},{\"inputs\":[{\"internalType\":\"uint256[]\",\"name\":\"slotIds\",\"type\":\"uint256[]\"},{\"internalType\":\"uint256\",\"name\":\"value\",\"type\":\"uint256\"}],\"name\":\"writeSlots\",\"outputs\":[],\"stateMutability\":\"nonpayable\",\"type\":\"function\"}]",
	Bin: "0x6080604052348015600e575f5ffd5b5061040f8061001c5f395ff3fe608060405234801561000f575f5ffd5b506004361061003f575f3560e01c80632c36fca0146100435780636e3742541461005f57806379f2ffc61461008f575b5f5ffd5b61005d60048036038101906100589190610256565b6100ab565b005b610079600480360381019061007491906102b3565b61010d565b604051610086919061030d565b60405180910390f35b6100a960048036038101906100a49190610256565b610169565b005b5f5f90505b8383905081101561010757815f5f8686858181106100d1576100d0610326565b5b9050602002013581526020019081526020015f205f8282546100f39190610380565b9250508190555080806001019150506100b0565b50505050565b5f5f5f90505b83839050811015610162575f5f85858481811061013357610132610326565b5b9050602002013581526020019081526020015f2054826101539190610380565b91508080600101915050610113565b5092915050565b5f5f90505b838390508110156101b457815f5f86868581811061018f5761018e610326565b5b9050602002013581526020019081526020015f2081905550808060010191505061016e565b50505050565b5f5ffd5b5f5ffd5b5f5ffd5b5f5ffd5b5f5ffd5b5f5f83601f8401126101e3576101e26101c2565b5b8235905067ffffffffffffffff811115610200576101ff6101c6565b5b60208301915083602082028301111561021c5761021b6101ca565b5b9250929050565b5f819050919050565b61023581610223565b811461023f575f5ffd5b50565b5f813590506102508161022c565b92915050565b5f5f5f6040848603121561026d5761026c6101ba565b5b5f84013567ffffffffffffffff81111561028a576102896101be565b5b610296868287016101ce565b935093505060206102a986828701610242565b9150509250925092565b5f5f602083850312156102c9576102c86101ba565b5b5f83013567ffffffffffffffff8111156102e6576102e56101be565b5b6102f2858286016101ce565b92509250509250929050565b61030781610223565b82525050565b5f6020820190506103205f8301846102fe565b92915050565b7f4e487b71000000000000000000000000000000000000000000000000000000005f52603260045260245ffd5b7f4e487b71000000000000000000000000000000000000000000000000000000005f52601160045260245ffd5b5f61038a82610223565b915061039583610223565b92508282019050808211156103ad576103ac610353565b5b9291505056fea26469706673582212200cf30af6a4f57bec063fd0bbc75bb131aded0a440ef22fa84a7053727c1d329564736f6c637828302e382e33352d646576656c6f702e323032362e332e31372b636f6d6d69742e32323436343962310059",
}

// BenchmarkStorageABI is the input ABI used to generate the binding from.
// Deprecated: Use BenchmarkStorageMetaData.ABI instead.
var BenchmarkStorageABI = BenchmarkStorageMetaData.ABI

// BenchmarkStorageBin is the compiled bytecode used for deploying new contracts.
// Deprecated: Use BenchmarkStorageMetaData.Bin instead.
var BenchmarkStorageBin = BenchmarkStorageMetaData.Bin

// DeployBenchmarkStorage deploys a new Ethereum contract, binding an instance of BenchmarkStorage to it.
func DeployBenchmarkStorage(auth *bind.TransactOpts, backend bind.ContractBackend) (common.Address, *types.Transaction, *BenchmarkStorage, error) {
	parsed, err := BenchmarkStorageMetaData.GetAbi()
	if err != nil {
		return common.Address{}, nil, nil, err
	}
	if parsed == nil {
		return common.Address{}, nil, nil, errors.New("GetABI returned nil")
	}

	address, tx, contract, err := bind.DeployContract(auth, *parsed, common.FromHex(BenchmarkStorageBin), backend)
	if err != nil {
		return common.Address{}, nil, nil, err
	}
	return address, tx, &BenchmarkStorage{BenchmarkStorageCaller: BenchmarkStorageCaller{contract: contract}, BenchmarkStorageTransactor: BenchmarkStorageTransactor{contract: contract}, BenchmarkStorageFilterer: BenchmarkStorageFilterer{contract: contract}}, nil
}

// BenchmarkStorage is an auto generated Go binding around an Ethereum contract.
type BenchmarkStorage struct {
	BenchmarkStorageCaller     // Read-only binding to the contract
	BenchmarkStorageTransactor // Write-only binding to the contract
	BenchmarkStorageFilterer   // Log filterer for contract events
}

// BenchmarkStorageCaller is an auto generated read-only Go binding around an Ethereum contract.
type BenchmarkStorageCaller struct {
	contract *bind.BoundContract // Generic contract wrapper for the low level calls
}

// BenchmarkStorageTransactor is an auto generated write-only Go binding around an Ethereum contract.
type BenchmarkStorageTransactor struct {
	contract *bind.BoundContract // Generic contract wrapper for the low level calls
}

// BenchmarkStorageFilterer is an auto generated log filtering Go binding around an Ethereum contract events.
type BenchmarkStorageFilterer struct {
	contract *bind.BoundContract // Generic contract wrapper for the low level calls
}

// BenchmarkStorageSession is an auto generated Go binding around an Ethereum contract,
// with pre-set call and transact options.
type BenchmarkStorageSession struct {
	Contract     *BenchmarkStorage // Generic contract binding to set the session for
	CallOpts     bind.CallOpts     // Call options to use throughout this session
	TransactOpts bind.TransactOpts // Transaction auth options to use throughout this session
}

// BenchmarkStorageCallerSession is an auto generated read-only Go binding around an Ethereum contract,
// with pre-set call options.
type BenchmarkStorageCallerSession struct {
	Contract *BenchmarkStorageCaller // Generic contract caller binding to set the session for
	CallOpts bind.CallOpts           // Call options to use throughout this session
}

// BenchmarkStorageTransactorSession is an auto generated write-only Go binding around an Ethereum contract,
// with pre-set transact options.
type BenchmarkStorageTransactorSession struct {
	Contract     *BenchmarkStorageTransactor // Generic contract transactor binding to set the session for
	TransactOpts bind.TransactOpts           // Transaction auth options to use throughout this session
}

// BenchmarkStorageRaw is an auto generated low-level Go binding around an Ethereum contract.
type BenchmarkStorageRaw struct {
	Contract *BenchmarkStorage // Generic contract binding to access the raw methods on
}

// BenchmarkStorageCallerRaw is an auto generated low-level read-only Go binding around an Ethereum contract.
type BenchmarkStorageCallerRaw struct {
	Contract *BenchmarkStorageCaller // Generic read-only contract binding to access the raw methods on
}

// BenchmarkStorageTransactorRaw is an auto generated low-level write-only Go binding around an Ethereum contract.
type BenchmarkStorageTransactorRaw struct {
	Contract *BenchmarkStorageTransactor // Generic write-only contract binding to access the raw methods on
}

// NewBenchmarkStorage creates a new instance of BenchmarkStorage, bound to a specific deployed contract.
func NewBenchmarkStorage(address common.Address, backend bind.ContractBackend) (*BenchmarkStorage, error) {
	contract, err := bindBenchmarkStorage(address, backend, backend, backend)
	if err != nil {
		return nil, err
	}
	return &BenchmarkStorage{BenchmarkStorageCaller: BenchmarkStorageCaller{contract: contract}, BenchmarkStorageTransactor: BenchmarkStorageTransactor{contract: contract}, BenchmarkStorageFilterer: BenchmarkStorageFilterer{contract: contract}}, nil
}

// NewBenchmarkStorageCaller creates a new read-only instance of BenchmarkStorage, bound to a specific deployed contract.
func NewBenchmarkStorageCaller(address common.Address, caller bind.ContractCaller) (*BenchmarkStorageCaller, error) {
	contract, err := bindBenchmarkStorage(address, caller, nil, nil)
	if err != nil {
		return nil, err
	}
	return &BenchmarkStorageCaller{contract: contract}, nil
}

// NewBenchmarkStorageTransactor creates a new write-only instance of BenchmarkStorage, bound to a specific deployed contract.
func NewBenchmarkStorageTransactor(address common.Address, transactor bind.ContractTransactor) (*BenchmarkStorageTransactor, error) {
	contract, err := bindBenchmarkStorage(address, nil, transactor, nil)
	if err != nil {
		return nil, err
	}
	return &BenchmarkStorageTransactor{contract: contract}, nil
}

// NewBenchmarkStorageFilterer creates a new log filterer instance of BenchmarkStorage, bound to a specific deployed contract.
func NewBenchmarkStorageFilterer(address common.Address, filterer bind.ContractFilterer) (*BenchmarkStorageFilterer, error) {
	contract, err := bindBenchmarkStorage(address, nil, nil, filterer)
	if err != nil {
		return nil, err
	}
	return &BenchmarkStorageFilterer{contract: contract}, nil
}

// bindBenchmarkStorage binds a generic wrapper to an already deployed contract.
func bindBenchmarkStorage(address common.Address, caller bind.ContractCaller, transactor bind.ContractTransactor, filterer bind.ContractFilterer) (*bind.BoundContract, error) {
	parsed, err := BenchmarkStorageMetaData.GetAbi()
	if err != nil {
		return nil, err
	}
	return bind.NewBoundContract(address, *parsed, caller, transactor, filterer), nil
}

// Call invokes the (constant) contract method with params as input values and
// sets the output to result. The result type might be a single field for simple
// returns, a slice of interfaces for anonymous returns and a struct for named
// returns.
func (_BenchmarkStorage *BenchmarkStorageRaw) Call(opts *bind.CallOpts, result *[]interface{}, method string, params ...interface{}) error {
	return _BenchmarkStorage.Contract.BenchmarkStorageCaller.contract.Call(opts, result, method, params...)
}

// Transfer initiates a plain transaction to move funds to the contract, calling
// its default method if one is available.
func (_BenchmarkStorage *BenchmarkStorageRaw) Transfer(opts *bind.TransactOpts) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.BenchmarkStorageTransactor.contract.Transfer(opts)
}

// Transact invokes the (paid) contract method with params as input values.
func (_BenchmarkStorage *BenchmarkStorageRaw) Transact(opts *bind.TransactOpts, method string, params ...interface{}) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.BenchmarkStorageTransactor.contract.Transact(opts, method, params...)
}

// Call invokes the (constant) contract method with params as input values and
// sets the output to result. The result type might be a single field for simple
// returns, a slice of interfaces for anonymous returns and a struct for named
// returns.
func (_BenchmarkStorage *BenchmarkStorageCallerRaw) Call(opts *bind.CallOpts, result *[]interface{}, method string, params ...interface{}) error {
	return _BenchmarkStorage.Contract.contract.Call(opts, result, method, params...)
}

// Transfer initiates a plain transaction to move funds to the contract, calling
// its default method if one is available.
func (_BenchmarkStorage *BenchmarkStorageTransactorRaw) Transfer(opts *bind.TransactOpts) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.contract.Transfer(opts)
}

// Transact invokes the (paid) contract method with params as input values.
func (_BenchmarkStorage *BenchmarkStorageTransactorRaw) Transact(opts *bind.TransactOpts, method string, params ...interface{}) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.contract.Transact(opts, method, params...)
}

// ReadSlots is a free data retrieval call binding the contract method 0x6e374254.
//
// Solidity: function readSlots(uint256[] slotIds) view returns(uint256 sum)
func (_BenchmarkStorage *BenchmarkStorageCaller) ReadSlots(opts *bind.CallOpts, slotIds []*big.Int) (*big.Int, error) {
	var out []interface{}
	err := _BenchmarkStorage.contract.Call(opts, &out, "readSlots", slotIds)

	if err != nil {
		return *new(*big.Int), err
	}

	out0 := *abi.ConvertType(out[0], new(*big.Int)).(**big.Int)

	return out0, err

}

// ReadSlots is a free data retrieval call binding the contract method 0x6e374254.
//
// Solidity: function readSlots(uint256[] slotIds) view returns(uint256 sum)
func (_BenchmarkStorage *BenchmarkStorageSession) ReadSlots(slotIds []*big.Int) (*big.Int, error) {
	return _BenchmarkStorage.Contract.ReadSlots(&_BenchmarkStorage.CallOpts, slotIds)
}

// ReadSlots is a free data retrieval call binding the contract method 0x6e374254.
//
// Solidity: function readSlots(uint256[] slotIds) view returns(uint256 sum)
func (_BenchmarkStorage *BenchmarkStorageCallerSession) ReadSlots(slotIds []*big.Int) (*big.Int, error) {
	return _BenchmarkStorage.Contract.ReadSlots(&_BenchmarkStorage.CallOpts, slotIds)
}

// IncrementSlots is a paid mutator transaction binding the contract method 0x2c36fca0.
//
// Solidity: function incrementSlots(uint256[] slotIds, uint256 delta) returns()
func (_BenchmarkStorage *BenchmarkStorageTransactor) IncrementSlots(opts *bind.TransactOpts, slotIds []*big.Int, delta *big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.contract.Transact(opts, "incrementSlots", slotIds, delta)
}

// IncrementSlots is a paid mutator transaction binding the contract method 0x2c36fca0.
//
// Solidity: function incrementSlots(uint256[] slotIds, uint256 delta) returns()
func (_BenchmarkStorage *BenchmarkStorageSession) IncrementSlots(slotIds []*big.Int, delta *big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.IncrementSlots(&_BenchmarkStorage.TransactOpts, slotIds, delta)
}

// IncrementSlots is a paid mutator transaction binding the contract method 0x2c36fca0.
//
// Solidity: function incrementSlots(uint256[] slotIds, uint256 delta) returns()
func (_BenchmarkStorage *BenchmarkStorageTransactorSession) IncrementSlots(slotIds []*big.Int, delta *big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.IncrementSlots(&_BenchmarkStorage.TransactOpts, slotIds, delta)
}

// WriteSlots is a paid mutator transaction binding the contract method 0x79f2ffc6.
//
// Solidity: function writeSlots(uint256[] slotIds, uint256 value) returns()
func (_BenchmarkStorage *BenchmarkStorageTransactor) WriteSlots(opts *bind.TransactOpts, slotIds []*big.Int, value *big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.contract.Transact(opts, "writeSlots", slotIds, value)
}

// WriteSlots is a paid mutator transaction binding the contract method 0x79f2ffc6.
//
// Solidity: function writeSlots(uint256[] slotIds, uint256 value) returns()
func (_BenchmarkStorage *BenchmarkStorageSession) WriteSlots(slotIds []*big.Int, value *big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.WriteSlots(&_BenchmarkStorage.TransactOpts, slotIds, value)
}

// WriteSlots is a paid mutator transaction binding the contract method 0x79f2ffc6.
//
// Solidity: function writeSlots(uint256[] slotIds, uint256 value) returns()
func (_BenchmarkStorage *BenchmarkStorageTransactorSession) WriteSlots(slotIds []*big.Int, value *big.Int) (*types.Transaction, error) {
	return _BenchmarkStorage.Contract.WriteSlots(&_BenchmarkStorage.TransactOpts, slotIds, value)
}
